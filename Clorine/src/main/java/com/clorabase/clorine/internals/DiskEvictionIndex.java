package com.clorabase.clorine.internals;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;

/**
 * Maintains the bounded oldest-entry index used by the disk capacity policy.
 */
public final class DiskEvictionIndex {
    /**
     * Number of oldest entries retained between steady-state eviction scans.
     */
    private static final int WINDOW_SIZE = 128;
    private static final Comparator<Candidate> CANDIDATE_ORDER = Comparator.comparingLong((Candidate candidate) -> candidate.modifiedMillis).thenComparing(candidate -> candidate.fileName);

    private final File entriesDirectory;
    /**
     * Candidate mutations are independent of FileStore's serialized byte accounting.
     */
    private final Object lock = new Object();
    private final List<Candidate> candidates = new ArrayList<>();
    /** Physical index of the oldest live candidate; entries before it are discarded slots. */
    private int head;
    /**
     * Last (newest) entry selected by the scan; untracked entries are no older than this.
     */
    private volatile Candidate cutoff;
    /** Count of regular .clor files observed by the most recent initialization scan. */
    private volatile long initializedEntryCount;

    public DiskEvictionIndex(File entriesDirectory) {
        this.entriesDirectory = entriesDirectory;
    }

    /**
     * Recovers the exact entry byte total and preserves the oldest bounded candidate window
     * discovered during the same directory pass. If the startup deficit exceeds that window,
     * FileStore performs a bounded refill scan for the additional candidates it needs.
     */
    public long initialize(long maxDiskBytes) throws IOException {
        clear();
        initializedEntryCount = 0L;
        PriorityQueue<Candidate> oldestEntries = new PriorityQueue<>(WINDOW_SIZE,
                (first, second) -> CANDIDATE_ORDER.compare(second, first));
        long total = 0L;
        long fileCount = 0L;
        long windowBytes = 0L;
        try (java.nio.file.DirectoryStream<java.nio.file.Path> stream = Files.newDirectoryStream(entriesDirectory.toPath())) {
            for (java.nio.file.Path path : stream) {
                String name = path.getFileName().toString();
                if (!name.endsWith(".clor")) {
                    continue;
                }

                final BasicFileAttributes attributes;
                try {
                    attributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                } catch (NoSuchFileException e) {
                    // An entry removed concurrently with startup no longer contributes to usage.
                    continue;
                }
                if (!attributes.isRegularFile()) {
                    continue;
                }

                fileCount++;
                total = safeAdd(total, attributes.size());
                if (oldestEntries.size() < WINDOW_SIZE) {
                    Candidate candidate = new Candidate(path.toFile(), name, attributes);
                    oldestEntries.add(candidate);
                    windowBytes = safeAdd(windowBytes, candidate.length);
                } else {
                    Candidate newest = oldestEntries.peek();
                    long modified = attributes.lastModifiedTime().toMillis();
                    if (modified < newest.modifiedMillis
                            || (modified == newest.modifiedMillis && name.compareTo(newest.fileName) < 0)) {
                        windowBytes = Math.max(0L, windowBytes - oldestEntries.poll().length);
                        Candidate candidate = new Candidate(path.toFile(), name, attributes);
                        oldestEntries.add(candidate);
                        windowBytes = safeAdd(windowBytes, candidate.length);
                    }
                }
            }
        } catch (java.nio.file.DirectoryIteratorException e) {
            throw new IOException("Unable to list cache entries directory", e.getCause());
        }

        initializedEntryCount = fileCount;
        long requiredBytes = total > maxDiskBytes ? total - maxDiskBytes : 0L;
        List<Candidate> selected = new ArrayList<>(oldestEntries);
        selected.sort(CANDIDATE_ORDER);
        long selectedBytes = 0L;
        for (Candidate candidate : selected) {
            selectedBytes = safeAdd(selectedBytes, candidate.length);
        }

        // Preserve the oldest window even when startup is already within capacity. It was
        // identified by this directory pass and can service the first later capacity overflow
        // without immediately rescanning the directory. If a startup deficit exceeds the
        // bounded window's bytes, leave the list empty so FileStore can refill with enough
        // oldest candidates while keeping index memory bounded.
        if (requiredBytes == 0L || selectedBytes >= requiredBytes) {
            synchronized (lock) {
                candidates.clear();
                candidates.addAll(selected);
                head = 0;
                cutoff = candidates.isEmpty() ? null : candidates.getLast();
            }
        }
        return total;
    }

    /** Reports whether any regular entry files remain after the last initialization/repair pass. */
    public boolean hasInitializedEntries() {
        return initializedEntryCount > 0L;
    }

    /** Returns true when the current candidate window is empty and must be rebuilt. */
    public boolean needsRefill() {
        synchronized (lock) {
            return head >= candidates.size();
        }
    }

    public boolean hasWindow() {
        return cutoff != null;
    }

    /** Returns true when the current eviction scan extends beyond the steady-state window. */
    public boolean hasBulkWindow() {
        synchronized (lock) {
            return candidates.size() - head > WINDOW_SIZE;
        }
    }

    public Candidate candidateAt(int index) {
        synchronized (lock) {
            if (index < 0 || index >= candidates.size() - head) {
                return null;
            }
            return candidates.get(head + index);
        }
    }

    public boolean hasEvictableCandidate(File protectedFile) {
        String protectedName = protectedFile == null ? null : protectedFile.getName();
        synchronized (lock) {
            for (int i = head; i < candidates.size(); i++) {
                // Candidates live directly in the entries directory, so filenames are the
                // same-file identity; comparing them avoids per-candidate File.equals work.
                Candidate candidate = candidates.get(i);
                if (!candidate.fileName.equals(protectedName)) {
                    return true;
                }
            }
            return false;
        }
    }

    public void refill(long requiredBytes) throws IOException {
        List<Candidate> selected = scanOldest(requiredBytes);
        synchronized (lock) {
            candidates.clear();
            candidates.addAll(selected);
            head = 0;
            cutoff = selected.isEmpty() ? null : selected.getLast();
        }
    }

    /**
     * Validates and evicts one candidate while holding the index lock. The action performs the
     * FileStore-owned deletion/accounting update, keeping recency changes atomic with eviction.
     */
    public EvictionResult evictCandidate(Candidate candidate, boolean captureKey, EvictionAction action) throws IOException {
        synchronized (lock) {
            int candidateIndex = findCandidateIndexLocked(candidate);
            if (candidateIndex < 0) {
                return EvictionResult.NOT_EVICTED;
            }

            final BasicFileAttributes attributes;
            try {
                attributes = Files.readAttributes(candidate.file.toPath(), BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            } catch (NoSuchFileException e) {
                initializedEntryCount = Math.max(0L, initializedEntryCount - 1L);
                removeCandidateAtLocked(candidateIndex);
                clearCutoffIfEmpty();
                return EvictionResult.NOT_EVICTED;
            }
            if (!attributes.isRegularFile()) {
                initializedEntryCount = Math.max(0L, initializedEntryCount - 1L);
                removeCandidateAtLocked(candidateIndex);
                clearCutoffIfEmpty();
                return EvictionResult.NOT_EVICTED;
            }

            int timestampOrder = Long.compare(attributes.lastModifiedTime().toMillis(), candidate.modifiedMillis);
            if (timestampOrder < 0 || !sameFileIdentity(candidate, attributes)) {
                // A clock rollback or replacement invalidates the proof that untracked entries
                // are newer. Rebuild the window before evicting anything else.
                clearLocked();
                return EvictionResult.RESCAN;
            }
            if (timestampOrder > 0) {
                // This entry was read/refreshed after the candidate window was built.
                removeCandidateAtLocked(candidateIndex);
                clearCutoffIfEmpty();
                return EvictionResult.NOT_EVICTED;
            }

            long length = attributes.size();
            String embeddedKey = action.delete(candidate.file, length, captureKey);
            initializedEntryCount = Math.max(0L, initializedEntryCount - 1L);
            removeCandidateAtLocked(candidateIndex);
            clearCutoffIfEmpty();
            return new EvictionResult(candidate.file, embeddedKey, false);
        }
    }

    public void updateAfterWrite(File target) {
        Candidate currentCutoff = cutoff;
        if (currentCutoff == null) {
            return;
        }
        synchronized (lock) {
            currentCutoff = cutoff;
            if (currentCutoff == null) {
                return;
            }
            removeCandidateLocked(target);
            // A fresh write is newer than the cutoff in normal operation. Keep the metadata
            // lookup for coarse timestamps and clock rollback, where filename tie-breaking
            // or the actual modified time can still affect the bounded LRU window.
            if (System.currentTimeMillis() > currentCutoff.modifiedMillis + 1_000L) {
                clearCutoffIfEmpty();
                return;
            }
            try {
                BasicFileAttributes attributes = Files.readAttributes(target.toPath(), BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                if (!attributes.isRegularFile()) {
                    clearLocked();
                    return;
                }
                Candidate updated = new Candidate(target, target.getName(), attributes);
                if (CANDIDATE_ORDER.compare(updated, cutoff) < 0) {
                    int insertionPoint = head;
                    while (insertionPoint < candidates.size()
                            && CANDIDATE_ORDER.compare(candidates.get(insertionPoint), updated) <= 0) {
                        insertionPoint++;
                    }
                    candidates.add(insertionPoint, updated);
                    if (candidates.size() - head > WINDOW_SIZE) {
                        candidates.removeLast();
                        cutoff = candidates.getLast();
                    }
                }
                clearCutoffIfEmpty();
            } catch (IOException e) {
                // Candidate maintenance is an optimization only. A failed metadata read falls
                // back to a fresh directory scan rather than failing an otherwise durable write.
                clearLocked();
            }
        }
    }

    public void markRecentlyUsed(File file, long refreshedMillis) {
        if (cutoff == null) {
            return;
        }
        String targetName = file.getName();
        synchronized (lock) {
            for (int i = head; i < candidates.size(); i++) {
                Candidate candidate = candidates.get(i);
                if (candidate.fileName.equals(targetName)) {
                    if (refreshedMillis < candidate.modifiedMillis) {
                        clearLocked();
                    } else {
                        removeCandidateAtLocked(i);
                        clearCutoffIfEmpty();
                    }
                    return;
                }
            }
        }
    }

    public void remove(File file) {
        if (cutoff == null) {
            return;
        }
        synchronized (lock) {
            removeCandidateLocked(file);
            clearCutoffIfEmpty();
        }
    }

    /**
     * Temporarily removes a write-protected candidate from the active eviction window.
     * FileStore restores it after the current eviction pass, allowing every actual victim
     * in that pass to be removed from the head without repeated middle-of-list shifts.
     */
    public Candidate suspendOldestCandidate(File file) {
        if (file == null) {
            return null;
        }
        synchronized (lock) {
            if (head >= candidates.size()) {
                return null;
            }
            Candidate candidate = candidates.get(head);
            if (!candidate.fileName.equals(file.getName())) {
                return null;
            }
            removeCandidateAtLocked(head);
            clearCutoffIfEmpty();
            return candidate;
        }
    }

    /** Restores a temporarily suspended protected candidate to its original sorted position. */
    public void restoreCandidate(Candidate candidate) {
        if (candidate == null) {
            return;
        }
        synchronized (lock) {
            for (int i = head; i < candidates.size(); i++) {
                if (candidates.get(i) == candidate) {
                    return;
                }
            }
            int insertionPoint = head;
            while (insertionPoint < candidates.size()
                    && CANDIDATE_ORDER.compare(candidates.get(insertionPoint), candidate) <= 0) {
                insertionPoint++;
            }
            candidates.add(insertionPoint, candidate);
            if (cutoff == null || CANDIDATE_ORDER.compare(candidate, cutoff) > 0) {
                cutoff = candidate;
            }
        }
    }

    public void trimToWindow() {
        synchronized (lock) {
            if (candidates.size() - head > WINDOW_SIZE) {
                // An oversized bulk window needs one full compaction before trimming.
                compactHeadLocked();
                if (candidates.size() > WINDOW_SIZE) {
                    candidates.subList(WINDOW_SIZE, candidates.size()).clear();
                }
            } else {
                // Steady-state windows keep at most WINDOW_SIZE live entries, so discarding
                // the compacted prefix amortizes without touching the live suffix.
                compactHeadIfNeededLocked();
            }
            cutoff = head >= candidates.size() ? null : candidates.getLast();
        }
    }

    public void clear() {
        synchronized (lock) {
            clearLocked();
        }
    }

    private List<Candidate> scanOldest(long requiredBytes) throws IOException {
        PriorityQueue<Candidate> newestFirst = new PriorityQueue<>(WINDOW_SIZE, (first, second) -> CANDIDATE_ORDER.compare(second, first));
        long selectedBytes = 0L;
        try (java.nio.file.DirectoryStream<java.nio.file.Path> stream = Files.newDirectoryStream(entriesDirectory.toPath())) {
            for (java.nio.file.Path path : stream) {
                String name = path.getFileName().toString();
                if (!name.endsWith(".clor")) {
                    continue;
                }
                BasicFileAttributes attributes = Files.readAttributes(path, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                if (!attributes.isRegularFile()) {
                    continue;
                }
                Candidate candidate = new Candidate(path.toFile(), name, attributes);
                if (newestFirst.size() < WINDOW_SIZE || selectedBytes < requiredBytes) {
                    newestFirst.add(candidate);
                    selectedBytes = safeAdd(selectedBytes, candidate.length);
                    while (newestFirst.size() > WINDOW_SIZE && selectedBytes - newestFirst.peek().length >= requiredBytes) {
                        selectedBytes -= newestFirst.poll().length;
                    }
                } else if (CANDIDATE_ORDER.compare(candidate, newestFirst.peek()) < 0) {
                    newestFirst.add(candidate);
                    selectedBytes = safeAdd(selectedBytes, candidate.length);
                    while (newestFirst.size() > WINDOW_SIZE && selectedBytes - newestFirst.peek().length >= requiredBytes) {
                        selectedBytes -= newestFirst.poll().length;
                    }
                }
            }
        } catch (java.nio.file.DirectoryIteratorException e) {
            throw new IOException("Unable to list cache entries directory", e.getCause());
        }
        // Best-effort close during eviction.

        List<Candidate> result = new ArrayList<>(newestFirst);
        result.sort(CANDIDATE_ORDER);
        return result;
    }

    private void removeCandidateLocked(File file) {
        String targetName = file.getName();
        for (int i = candidates.size() - 1; i >= head; i--) {
            if (candidates.get(i).fileName.equals(targetName)) {
                if (i == head) {
                    candidates.set(i, null);
                    head++;
                } else {
                    candidates.remove(i);
                }
            }
        }
        compactHeadIfNeededLocked();
    }

    private void clearCutoffIfEmpty() {
        if (head >= candidates.size()) {
            candidates.clear();
            head = 0;
            cutoff = null;
        }
    }

    private void clearLocked() {
        candidates.clear();
        head = 0;
        cutoff = null;
    }

    /**
     * Finds a live candidate, taking the common oldest-entry path in constant time.
     * Non-head lookups remain linear because callers may intentionally skip a protected file.
     */
    private int findCandidateIndexLocked(Candidate candidate) {
        if (head < candidates.size() && candidates.get(head) == candidate) {
            return head;
        }
        for (int i = head + 1; i < candidates.size(); i++) {
            if (candidates.get(i) == candidate) {
                return i;
            }
        }
        return -1;
    }

    /** Removes the head without shifting the remaining candidate references. */
    private void removeCandidateAtLocked(int candidateIndex) {
        if (candidateIndex == head) {
            candidates.set(head, null);
            head++;
            compactHeadIfNeededLocked();
        } else {
            candidates.remove(candidateIndex);
        }
    }

    /** Compacts discarded prefix slots only after they reach half of the backing list. */
    private void compactHeadIfNeededLocked() {
        if (head == 0) {
            return;
        }
        if (head >= candidates.size()) {
            candidates.clear();
            head = 0;
            return;
        }
        if (head >= (candidates.size() + 1) / 2) {
            compactHeadLocked();
        }
    }

    /** Removes the discarded prefix in one amortized-linear compaction. */
    private void compactHeadLocked() {
        if (head == 0) {
            return;
        }
        if (head >= candidates.size()) {
            candidates.clear();
        } else {
            candidates.subList(0, head).clear();
        }
        head = 0;
    }

    private static boolean sameFileIdentity(Candidate candidate, BasicFileAttributes current) {
        Object currentFileKey = current.fileKey();
        if (candidate.fileKey != null && currentFileKey != null) {
            return candidate.fileKey.equals(currentFileKey);
        }
        FileTime currentCreationTime = current.creationTime();
        return candidate.creationTime == null || currentCreationTime == null || candidate.creationTime.equals(currentCreationTime);
    }

    private static long safeAdd(long first, long second) {
        if (Long.MAX_VALUE - first < second) {
            return Long.MAX_VALUE;
        }
        return first + second;
    }

    public interface EvictionAction {
        String delete(File file, long length, boolean captureKey) throws IOException;
    }

    public static final class Candidate {
        private final File file;
        private final String fileName;
        private final long modifiedMillis;
        private final long length;
        private final Object fileKey;
        private final FileTime creationTime;

        private Candidate(File file, String fileName, BasicFileAttributes attributes) {
            this.file = file;
            this.fileName = fileName;
            this.modifiedMillis = attributes.lastModifiedTime().toMillis();
            this.length = attributes.size();
            this.fileKey = attributes.fileKey();
            this.creationTime = attributes.creationTime();
        }

        public File file() {
            return file;
        }
    }

    public static final class EvictionResult {
        private static final EvictionResult NOT_EVICTED = new EvictionResult(null, null, false);
        private static final EvictionResult RESCAN = new EvictionResult(null, null, true);

        private final File file;
        private final String embeddedKey;
        private final boolean rescanRequired;

        private EvictionResult(File file, String embeddedKey, boolean rescanRequired) {
            this.file = file;
            this.embeddedKey = embeddedKey;
            this.rescanRequired = rescanRequired;
        }

        public boolean wasEvicted() {
            return file != null;
        }

        public boolean requiresRescan() {
            return rescanRequired;
        }

        public File file() {
            return file;
        }

        public String embeddedKey() {
            return embeddedKey;
        }
    }
}

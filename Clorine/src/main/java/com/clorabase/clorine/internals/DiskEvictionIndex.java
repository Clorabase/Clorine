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
    private static final Comparator<Candidate> CANDIDATE_ORDER = Comparator.comparingLong((Candidate candidate) -> candidate.modifiedMillis).thenComparing(candidate -> candidate.file.getName());

    private final File entriesDirectory;
    /**
     * Candidate mutations are independent of FileStore's serialized byte accounting.
     */
    private final Object lock = new Object();
    private final List<Candidate> candidates = new ArrayList<>();
    /**
     * Last (newest) entry selected by the scan; untracked entries are no older than this.
     */
    private volatile Candidate cutoff;

    public DiskEvictionIndex(File entriesDirectory) {
        this.entriesDirectory = entriesDirectory;
    }

    /**
     * Recovers the exact entry byte total and seeds the oldest window from the same directory
     * pass when that window can satisfy the startup capacity deficit.
     */
    public long initialize(long maxDiskBytes) throws IOException {
        clear();
        PriorityQueue<Candidate> oldestEntries = new PriorityQueue<>(WINDOW_SIZE, (first, second) -> CANDIDATE_ORDER.compare(second, first));
        long total = 0L;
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

                total = safeAdd(total, attributes.size());
                if (oldestEntries.size() < WINDOW_SIZE) {
                    Candidate candidate = new Candidate(path.toFile(), attributes);
                    oldestEntries.add(candidate);
                    windowBytes = safeAdd(windowBytes, candidate.length);
                } else {
                    Candidate newest = oldestEntries.peek();
                    long modified = attributes.lastModifiedTime().toMillis();
                    if (modified < newest.modifiedMillis || (modified == newest.modifiedMillis && name.compareTo(newest.file.getName()) < 0)) {
                        windowBytes -= Objects.requireNonNull(oldestEntries.poll()).length;
                        Candidate candidate = new Candidate(path.toFile(), attributes);
                        oldestEntries.add(candidate);
                        windowBytes = safeAdd(windowBytes, candidate.length);
                    }
                }
            }
        } catch (java.nio.file.DirectoryIteratorException e) {
            throw new IOException("Unable to list cache entries directory", e.getCause());
        }

        long requiredBytes = total > maxDiskBytes ? total - maxDiskBytes : 0L;
        if (requiredBytes > 0L && windowBytes >= requiredBytes) {
            List<Candidate> selected = new ArrayList<>(oldestEntries);
            selected.sort(CANDIDATE_ORDER);
            synchronized (lock) {
                candidates.clear();
                candidates.addAll(selected);
                cutoff = selected.isEmpty() ? null : selected.getLast();
            }
        }
        return total;
    }

    public boolean hasCandidates() {
        synchronized (lock) {
            return candidates.isEmpty();
        }
    }

    public boolean hasWindow() {
        return cutoff != null;
    }

    public Candidate candidateAt(int index) {
        synchronized (lock) {
            return index < candidates.size() ? candidates.get(index) : null;
        }
    }

    public boolean hasEvictableCandidate(File protectedFile) {
        synchronized (lock) {
            for (Candidate candidate : candidates) {
                if (!candidate.file.equals(protectedFile)) {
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
            cutoff = selected.isEmpty() ? null : selected.getLast();
        }
    }

    /**
     * Validates and evicts one candidate while holding the index lock. The action performs the
     * FileStore-owned deletion/accounting update, keeping recency changes atomic with eviction.
     */
    public EvictionResult evictCandidate(Candidate candidate, boolean captureKey, EvictionAction action) throws IOException {
        synchronized (lock) {
            int candidateIndex = candidates.indexOf(candidate);
            if (candidateIndex < 0) {
                return EvictionResult.NOT_EVICTED;
            }

            final BasicFileAttributes attributes;
            try {
                attributes = Files.readAttributes(candidate.file.toPath(), BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            } catch (NoSuchFileException e) {
                candidates.remove(candidateIndex);
                clearCutoffIfEmpty();
                return EvictionResult.NOT_EVICTED;
            }
            if (!attributes.isRegularFile()) {
                candidates.remove(candidateIndex);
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
                candidates.remove(candidateIndex);
                clearCutoffIfEmpty();
                return EvictionResult.NOT_EVICTED;
            }

            long length = attributes.size();
            String embeddedKey = action.delete(candidate.file, length, captureKey);
            candidates.remove(candidateIndex);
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
                Candidate updated = new Candidate(target, attributes);
                if (CANDIDATE_ORDER.compare(updated, cutoff) < 0) {
                    int insertionPoint = 0;
                    while (insertionPoint < candidates.size() && CANDIDATE_ORDER.compare(candidates.get(insertionPoint), updated) <= 0) {
                        insertionPoint++;
                    }
                    candidates.add(insertionPoint, updated);
                    if (candidates.size() > WINDOW_SIZE) {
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
        synchronized (lock) {
            for (int i = 0; i < candidates.size(); i++) {
                Candidate candidate = candidates.get(i);
                if (candidate.file.equals(file)) {
                    if (refreshedMillis < candidate.modifiedMillis) {
                        clearLocked();
                    } else {
                        candidates.remove(i);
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

    public void trimToWindow() {
        synchronized (lock) {
            while (candidates.size() > WINDOW_SIZE) {
                candidates.removeLast();
            }
            if (candidates.isEmpty()) {
                cutoff = null;
            } else if (candidates.size() == WINDOW_SIZE) {
                cutoff = candidates.getLast();
            }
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
                Candidate candidate = new Candidate(path.toFile(), attributes);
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
        for (int i = candidates.size() - 1; i >= 0; i--) {
            if (candidates.get(i).file.equals(file)) {
                candidates.remove(i);
            }
        }
    }

    private void clearCutoffIfEmpty() {
        if (candidates.isEmpty()) {
            cutoff = null;
        }
    }

    private void clearLocked() {
        candidates.clear();
        cutoff = null;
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
        private final long modifiedMillis;
        private final long length;
        private final Object fileKey;
        private final FileTime creationTime;

        private Candidate(File file, BasicFileAttributes attributes) {
            this.file = file;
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

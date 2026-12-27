package com.clorabase.clorine.internals;

import com.clorabase.clorine.codecs.Utf8Codec;

import java.io.EOFException;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;

/**
 * Coordinates disk entry I/O, exact byte accounting, and capacity enforcement.
 */
public final class FileStore {
    public static final long DISK_READ_REFRESH_MILLIS = 60_000L;
    private final File rootDirectory;
    private final File entriesDirectory;
    private final File temporaryDirectory;
    private final EntryFileIO entryFileIO;
    private final DiskEvictionIndex evictionIndex;
    /** Serializes exact byte-accounting changes, including invalid-file cleanup from readers. */
    private final Object accountingLock = new Object();
    /**
     * Exact byte count; mutations are ordered, with concurrent invalid-read cleanup serialized.
     */
    private long diskBytes;
    /** Bytes reserved by the root-level standalone.clor file, which is not in entries/. */
    private long externalDiskBytes;
    private final DiskEvictionIndex.EvictionAction evictionAction;

    public FileStore(File rootDirectory) throws IOException {
        this.rootDirectory = rootDirectory;
        this.entriesDirectory = new File(rootDirectory, "entries");
        this.temporaryDirectory = new File(rootDirectory, "temporary");
        initializeDirectories();
        this.entryFileIO = new EntryFileIO(entriesDirectory, temporaryDirectory);
        this.evictionIndex = new DiskEvictionIndex(entriesDirectory);
        this.evictionAction = new DiskEvictionIndex.EvictionAction() {
            @Override
            public String delete(File file, long length, boolean captureKey) throws IOException {
                return deleteEvictedEntry(file, length, captureKey);
            }
        };
        cleanTemporaryDirectory();
    }

    public void initializeDiskUsage(long maxDiskBytes) throws IOException {
        initializeDiskUsage(maxDiskBytes, 0L);
    }

    /** Includes root-level cache files in the shared disk capacity calculation. */
    public void initializeDiskUsage(long maxDiskBytes, long externalBytes) throws IOException {
        initializeDiskUsageAndCheckEntries(maxDiskBytes, externalBytes);
    }

    /**
     * Includes root-level cache files in the shared disk-capacity calculation and reports
     * whether any POJO entry files remain after startup capacity enforcement. The legacy
     * void overloads remain available for package-level callers that do not need this result.
     */
    public boolean initializeDiskUsageAndCheckEntries(long maxDiskBytes, long externalBytes) throws IOException {
        if (externalBytes < 0L) {
            throw new IOException("External cache file size must not be negative");
        }
        synchronized (accountingLock) {
            externalDiskBytes = externalBytes;
            diskBytes = safeAdd(evictionIndex.initialize(maxDiskBytes), externalDiskBytes);
            evictIfRequired(maxDiskBytes, null, null);
            // Use the scan's file count rather than byte totals so even zero-length/corrupt
            // .clor files remain discoverable after startup capacity enforcement.
            return evictionIndex.hasInitializedEntries();
        }
    }

    /** Sentinel returned when an external-file size update requires POJO eviction. */
    public static final long EXTERNAL_UPDATE_REQUIRES_EVICTION = -1L;

    /**
     * Attempts to update the reserved size of a root-level file without taking the global I/O
     * barrier. The exact byte counter and its capacity decision are atomic with respect to POJO
     * commits under {@code accountingLock}. A caller may publish the external file immediately
     * when this method succeeds; if it returns {@link #EXTERNAL_UPDATE_REQUIRES_EVICTION}, the
     * caller must acquire the global write barrier and retry with
     * {@link #updateExternalDiskBytesAndGetPrevious(long, long, EvictionListener)}.
     *
     * @return the previously reserved external size, or
     *         {@link #EXTERNAL_UPDATE_REQUIRES_EVICTION} without changing accounting
     */
    public long tryUpdateExternalDiskBytesWithoutEviction(long newExternalBytes, long maxDiskBytes)
            throws IOException {
        synchronized (accountingLock) {
            validateExternalDiskBytes(newExternalBytes);
            long nonExternalBytes = Math.max(0L, diskBytes - externalDiskBytes);
            long nextTotal = safeAdd(nonExternalBytes, newExternalBytes);
            if (nextTotal > maxDiskBytes) {
                return EXTERNAL_UPDATE_REQUIRES_EVICTION;
            }
            long previousExternalBytes = externalDiskBytes;
            diskBytes = nextTotal;
            externalDiskBytes = newExternalBytes;
            return previousExternalBytes;
        }
    }

    /**
     * Updates the reserved size of a root-level file and evicts ordinary entries if needed.
     * Callers must hold the global I/O write barrier. Returns the previous tracked size so callers
     * do not need a separate filesystem stat to support rollback.
     */
    public long updateExternalDiskBytesAndGetPrevious(long newExternalBytes, long maxDiskBytes,
                                                       EvictionListener listener) throws IOException {
        synchronized (accountingLock) {
            validateExternalDiskBytes(newExternalBytes);
            long previousExternalBytes = externalDiskBytes;
            diskBytes = safeAdd(Math.max(0L, diskBytes - previousExternalBytes), newExternalBytes);
            externalDiskBytes = newExternalBytes;
            try {
                evictIfRequired(maxDiskBytes, null, listener);
            } catch (IOException failure) {
                // Keep accounting consistent with the still-current external file. Ordinary entries
                // already evicted while trying to make room remain evicted, as with a failed write.
                diskBytes = safeAdd(Math.max(0L, diskBytes - newExternalBytes), previousExternalBytes);
                externalDiskBytes = previousExternalBytes;
                throw failure;
            }
            return previousExternalBytes;
        }
    }

    /** Compatibility API retained for existing callers. */
    public void updateExternalDiskBytes(long newExternalBytes, long maxDiskBytes,
                                        EvictionListener listener) throws IOException {
        updateExternalDiskBytesAndGetPrevious(newExternalBytes, maxDiskBytes, listener);
    }

    private static void validateExternalDiskBytes(long externalBytes) throws IOException {
        if (externalBytes < 0L) {
            throw new IOException("External cache file size must not be negative");
        }
    }

    public File fileForKey(String key) {
        return entryFileIO.fileForKey(key);
    }

    public File fileForKey(byte[] keyBytes) {
        return entryFileIO.fileForKey(keyBytes);
    }

    public boolean entryExists(String key) {
        return entryFileIO.entryExists(key);
    }

    public boolean entryExists(File file) {
        return entryFileIO.entryExists(file);
    }

    public static long completeFileSize(String key, int payloadSize) {
        return EntryFileIO.completeFileSize(key, payloadSize);
    }

    public static long completeFileSize(byte[] keyBytes, int payloadSize) {
        return EntryFileIO.completeFileSize(keyBytes, payloadSize);
    }

    public void write(String key, byte[] payload, long maxDiskBytes) throws IOException {
        write(key, payload, maxDiskBytes, null);
    }

    public void write(String key, byte[] payload, long maxDiskBytes, EvictionListener listener) throws IOException {
        byte[] keyBytes = Utf8Codec.encodeCacheKey(key);
        write(fileForKey(keyBytes), keyBytes, payload, maxDiskBytes, listener);
    }

    /**
     * Writes using already validated key bytes and a path cached by ClorineCache.
     */
    public void write(File target, byte[] keyBytes, byte[] payload, long maxDiskBytes, EvictionListener listener) throws IOException {
        write(target, keyBytes, payload, maxDiskBytes, -1L, listener);
    }

    /**
     * Writes an entry using a caller-known previous size when available. A negative size means
     * that the target must be inspected, which is required for reopened caches or when an
     * earlier mutation for the same key is still queued.
     *
     * @return the exact physical size of the newly written cache file
     */
    public long write(File target, byte[] keyBytes, byte[] payload, long maxDiskBytes, long knownPreviousSize, EvictionListener listener) throws IOException {
        return write(target, keyBytes, payload, payload.length, maxDiskBytes, knownPreviousSize, listener);
    }

    /**
     * Writes a populated payload slice without copying the encoder's capacity-sized buffer.
     */
    public long write(File target, byte[] keyBytes, byte[] payload, int payloadLength, long maxDiskBytes, long knownPreviousSize, EvictionListener listener) throws IOException {
        EntryFileIO.PreparedWrite prepared = prepareWrite(target, keyBytes, payload, payloadLength, maxDiskBytes);
        try {
            // Keep this compatibility entry point atomic with respect to other direct FileStore
            // mutations. DiskCoordinator uses the split operations under its own mutation and
            // entry locks so unrelated reads can proceed during ordinary commits.
            synchronized (accountingLock) {
                long writtenSize = commitPreparedWrite(prepared, knownPreviousSize);
                updateEvictionIndexAfterWrite(target);
                enforceDiskCapacity(maxDiskBytes, target, listener);
                return writtenSize;
            }
        } finally {
            entryFileIO.discardPreparedWrite(prepared);
        }
    }

    /**
     * Prepares a unique temporary file without changing visible entries or shared disk accounting.
     * DiskCoordinator invokes this before acquiring its mutation lock.
     */
    EntryFileIO.PreparedWrite prepareWrite(File target, byte[] keyBytes, byte[] payload,
                                           int payloadLength, long maxDiskBytes) throws IOException {
        long completeSize = EntryFileIO.completeFileSize(keyBytes, payloadLength);
        if (completeSize > maxDiskBytes) {
            throw new IOException("Entry exceeds configured disk capacity");
        }
        return entryFileIO.prepareWrite(target, keyBytes, payload, payloadLength);
    }

    void discardPreparedWrite(EntryFileIO.PreparedWrite prepared) {
        entryFileIO.discardPreparedWrite(prepared);
    }

    /**
     * Atomically replaces an entry and applies its exact byte delta. Caller must hold the target
     * entry's write stripe; different paths may commit concurrently. Only the exact byte-counter
     * adjustment is synchronized. Eviction-index maintenance and capacity enforcement are
     * separate so unrelated readers and writers can continue during ordinary commits.
     */
    long commitPreparedWrite(EntryFileIO.PreparedWrite prepared, long knownPreviousSize) throws IOException {
        // The caller holds the target path's exclusive stripe, so inspecting the old target and
        // atomically replacing it cannot race with another mutation of this key. Independent
        // target files can perform their filesystem commit concurrently.
        long previousSize = knownPreviousSize >= 0L ? knownPreviousSize : prepared.target.length();
        entryFileIO.commitPreparedWrite(prepared);
        long completeSize = prepared.completeSize;
        // Only the exact shared counter update is serialized; no filesystem operation is held
        // inside this monitor. The global I/O barrier makes capacity enforcement a stable snapshot.
        synchronized (accountingLock) {
            diskBytes = safeAdd(Math.max(0L, diskBytes - previousSize), completeSize);
        }
        return completeSize;
    }

    /**
     * Refreshes the bounded eviction window after a committed replacement. The index has its
     * own synchronization, so this metadata-only step does not require the global I/O lock.
     */
    void updateEvictionIndexAfterWrite(File target) {
        evictionIndex.updateAfterWrite(target);
    }

    /** Caller must serialize FileStore mutations. */
    boolean diskCapacityExceeded(long maxDiskBytes) {
        synchronized (accountingLock) {
            return diskBytes > maxDiskBytes;
        }
    }

    /** Caller must hold DiskCoordinator's global I/O write lock. */
    void enforceDiskCapacity(long maxDiskBytes, File protectedFile, EvictionListener listener) throws IOException {
        synchronized (accountingLock) {
            evictIfRequired(maxDiskBytes, protectedFile, listener);
        }
    }

    /**
     * Compatibility wrapper retained for existing package-level callers and tests.
     * ClorineCache uses the slice-returning variant to avoid copying the payload.
     */
    public byte[] readPayload(String key) throws IOException {
        EntryFileIO.PayloadBuffer buffer = readPayloadBuffer(fileForKey(key), key);
        if (buffer == null) {
            return null;
        }
        return java.util.Arrays.copyOfRange(buffer.data, buffer.offset, buffer.offset + buffer.length);
    }

    /**
     * Returns null for missing or invalid entries; genuine I/O errors are propagated.
     */
    public EntryFileIO.PayloadBuffer readPayloadBuffer(File file, String key) throws IOException {
        try {
            return entryFileIO.readPayloadBuffer(file, key);
        } catch (FileNotFoundException e) {
            if (!file.exists()) {
                return null;
            }
            throw e;
        } catch (EntryFileIO.InvalidFileException e) {
            // The entry handle is closed by EntryFileIO before cleanup is attempted.
            deleteInvalidBestEffort(file);
            return null;
        } catch (EOFException e) {
            deleteInvalidBestEffort(file);
            return null;
        }
    }

    /**
     * Cache read path: defer invalid-file deletion to DiskCoordinator so it can serialize with
     * same-path replacement and verify that the current file is still invalid.
     */
    public EntryFileIO.PayloadBuffer readPayloadBuffer(File file, String key,
                                                       DiskCoordinator coordinator) throws IOException {
        try {
            return entryFileIO.readPayloadBuffer(file, key);
        } catch (FileNotFoundException e) {
            if (!file.exists()) {
                return null;
            }
            throw e;
        } catch (EntryFileIO.InvalidFileException e) {
            coordinator.discardInvalidEntry(file, key, null);
            return null;
        } catch (EOFException e) {
            coordinator.discardInvalidEntry(file, key, null);
            return null;
        }
    }

    /**
     * Revalidates a failed read while the caller owns the target path's mutation lock. If the
     * file was replaced after the read began, a valid different payload is left untouched.
     */
    void discardInvalidIfUnchanged(File file, String key,
                                   EntryFileIO.PayloadBuffer expectedPayload) {
        // Small-file reads can be backed by EntryFileIO's reusable thread-local buffer. Preserve
        // the failed payload before the validation read below reuses that same storage.
        byte[] expectedBytes = expectedPayload == null ? null
                : java.util.Arrays.copyOfRange(expectedPayload.data, expectedPayload.offset,
                expectedPayload.offset + expectedPayload.length);
        try {
            EntryFileIO.PayloadBuffer current = entryFileIO.readPayloadBuffer(file, key);
            if (expectedBytes == null || !samePayload(current, expectedBytes)) {
                return;
            }
            delete(file);
        } catch (FileNotFoundException e) {
            if (!file.exists()) {
                return;
            }
            // A path that still exists but cannot be opened is not safe to remove based on a
            // stale read. A subsequent lookup can retry cleanup.
        } catch (EntryFileIO.InvalidFileException | EOFException e) {
            deleteInvalidBestEffort(file);
        } catch (IOException ignored) {
            // Cleanup remains best effort; the original read still resolves as a cache miss.
        }
    }

    private static boolean samePayload(EntryFileIO.PayloadBuffer current, byte[] expected) {
        return current.length == expected.length
                && Arrays.equals(
                        current.data, current.offset, current.offset + current.length,
                        expected, 0, expected.length);
    }

    public void discardInvalid(String key) {
        discardInvalid(fileForKey(key));
    }

    public void discardInvalid(File file) {
        deleteInvalidBestEffort(file);
    }

    /**
     * Refreshes a disk entry's modification time at most once per key per interval.
     * The caller retains the returned timestamp in its KeyState to avoid metadata
     * syscalls on hot L2 reads.
     */
    public long refreshReadTime(File file, long lastRefreshMillis) {
        long now = System.currentTimeMillis();
        if (lastRefreshMillis > 0L && now - lastRefreshMillis < DISK_READ_REFRESH_MILLIS) {
            return lastRefreshMillis;
        }

        long modified = file.lastModified();
        if (modified <= 0L || now - modified >= DISK_READ_REFRESH_MILLIS) {
            if (!file.setLastModified(now)) {
                return 0L;
            }
            evictionIndex.markRecentlyUsed(file, now);
            return now;
        }
        return modified;
    }

    public void delete(String key) throws IOException {
        delete(fileForKey(key));
    }

    /**
     * Deletes a known entry path using one metadata lookup for size accounting.
     */
    public void delete(File file) throws IOException {
        synchronized (accountingLock) {
            final BasicFileAttributes attributes;
            try {
                attributes = Files.readAttributes(file.toPath(), BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
            } catch (NoSuchFileException e) {
                evictionIndex.remove(file);
                return;
            }
            boolean trackedFile = attributes.isRegularFile();
            long length = trackedFile ? attributes.size() : 0L;
            if (!file.delete()) {
                throw new IOException("Unable to delete cache entry: " + file.getName());
            }
            evictionIndex.remove(file);
            if (trackedFile) {
                diskBytes = Math.max(0L, diskBytes - length);
            }
        }
    }

    public void clearEntries() throws IOException {
        synchronized (accountingLock) {
            evictionIndex.clear();
            File[] files = entriesDirectory.listFiles();
            if (files == null) {
                throw new IOException("Unable to list cache entries directory");
            }
            IOException failure = null;
            for (File file : files) {
                if (file.isFile() && file.getName().endsWith(".clor")) {
                    long length = file.length();
                    if (!file.delete()) {
                        if (failure == null) {
                            failure = new IOException("Unable to delete cache entry: " + file.getName());
                        }
                    } else {
                        diskBytes = Math.max(0L, diskBytes - length);
                    }
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }

    private void initializeDirectories() throws IOException {
        if (rootDirectory.exists() && !rootDirectory.isDirectory()) {
            throw new IOException("Cache root is not a directory: " + rootDirectory);
        }
        if (!rootDirectory.exists() && !rootDirectory.mkdirs() && !rootDirectory.isDirectory()) {
            throw new IOException("Unable to create cache root: " + rootDirectory);
        }
        ensureDirectory(entriesDirectory);
        ensureDirectory(temporaryDirectory);
    }

    private static void ensureDirectory(File directory) throws IOException {
        if (directory.exists() && !directory.isDirectory()) {
            throw new IOException("Cache path is not a directory: " + directory);
        }
        if (!directory.exists() && !directory.mkdirs() && !directory.isDirectory()) {
            throw new IOException("Unable to create directory: " + directory);
        }
    }

    private void cleanTemporaryDirectory() throws IOException {
        File[] files = temporaryDirectory.listFiles();
        if (files == null) {
            throw new IOException("Unable to list temporary directory");
        }
        for (File file : files) {
            deleteRecursively(file);
        }
    }

    private static void deleteRecursively(File file) throws IOException {
        if (file.isDirectory()) {
            File[] children = file.listFiles();
            if (children == null) {
                throw new IOException("Unable to inspect temporary path: " + file);
            }
            for (File child : children) {
                deleteRecursively(child);
            }
        }
        if (file.exists() && !file.delete()) {
            throw new IOException("Unable to remove stale temporary path: " + file);
        }
    }

    private void evictIfRequired(long maxDiskBytes, File protectedFile, EvictionListener listener) throws IOException {
        if (diskBytes <= maxDiskBytes) {
            return;
        }

        while (diskBytes > maxDiskBytes) {
            if (evictionIndex.needsRefill()) {
                evictionIndex.refill(diskBytes - maxDiskBytes);
            }
            if (evictionIndex.needsRefill()) {
                throw new IOException("Unable to satisfy configured disk capacity");
            }

            long bytesBefore = diskBytes;
            evictFromCandidates(maxDiskBytes, protectedFile, listener);
            if (diskBytes <= maxDiskBytes) {
                evictionIndex.trimToWindow();
                return;
            }

            // Refill when the current window was exhausted or contains only the write-protected
            // target. Re-scanning in bounded chunks keeps memory fixed while making progress even
            // when startup capacity enforcement must remove more than one window of entries.
            if (diskBytes == bytesBefore || !evictionIndex.hasEvictableCandidate(protectedFile)) {
                evictionIndex.clear();
            }
        }
    }

    private void evictFromCandidates(long maxDiskBytes, File protectedFile, EvictionListener listener) throws IOException {
        if (!evictionIndex.hasBulkWindow()) {
            int index = 0;
            while (diskBytes > maxDiskBytes) {
                DiskEvictionIndex.Candidate candidate = evictionIndex.candidateAt(index);
                if (candidate == null) {
                    return;
                }

                if (candidate.file().equals(protectedFile)) {
                    index++;
                    continue;
                }

                if (evictCandidate(candidate, listener)) {
                    return;
                }
                // The ordinary bounded window is small; preserve the established protected-file
                // skip behavior while front removals still advance the head in constant time.
            }
            return;
        }

        DiskEvictionIndex.Candidate suspendedProtected = null;
        boolean rescanRequired = false;
        try {
            while (diskBytes > maxDiskBytes) {
                DiskEvictionIndex.Candidate candidate = evictionIndex.candidateAt(0);
                if (candidate == null) {
                    return;
                }

                if (protectedFile != null && candidate.file().equals(protectedFile)) {
                    suspendedProtected = evictionIndex.suspendOldestCandidate(protectedFile);
                    // A concurrent read refresh may have removed/reordered the candidate
                    // between candidateAt() and suspension. Re-evaluate the current head.
                    continue;
                }

                if (evictCandidate(candidate, listener)) {
                    rescanRequired = true;
                    return;
                }
                // The head advances for every removed candidate. If a concurrent read refresh
                // removes the current head first, candidateAt(0) naturally observes its successor.
            }
        } finally {
            if (!rescanRequired) {
                evictionIndex.restoreCandidate(suspendedProtected);
            }
        }
    }

    /**
     * @return true when the candidate window became untrustworthy and must be rescanned.
     */
    private boolean evictCandidate(DiskEvictionIndex.Candidate candidate, EvictionListener listener) throws IOException {
        DiskEvictionIndex.EvictionResult result = evictionIndex.evictCandidate(
                candidate, listener != null && listener.requiresEmbeddedKey(), evictionAction);
        if (result.requiresRescan()) {
            return true;
        }
        if (result.wasEvicted() && listener != null) {
            listener.onEvicted(result.file(), result.embeddedKey());
        }
        return false;
    }

    private String deleteEvictedEntry(File file, long length, boolean captureKey) throws IOException {
        String embeddedKey = captureKey ? entryFileIO.keyForEntryFile(file, length) : null;
        if (!file.delete()) {
            throw new IOException("Unable to evict cache entry: " + file.getName());
        }
        diskBytes = Math.max(0L, diskBytes - length);
        return embeddedKey;
    }

    private static long safeAdd(long first, long second) {
        if (Long.MAX_VALUE - first < second) {
            return Long.MAX_VALUE;
        }
        return first + second;
    }

    private synchronized void deleteInvalidBestEffort(File file) {
        try {
            delete(file);
        } catch (IOException ignored) {
            // Invalid-entry cleanup is best effort; the read still returns a cache miss.
        }
    }

    public interface EvictionListener {
        void onEvicted(File file, String embeddedKey);

        /**
         * Whether eviction should extract the key embedded in the entry file before deletion.
         * Direct FileStore listeners retain the historical behavior by default.
         */
        default boolean requiresEmbeddedKey() {
            return true;
        }
    }
}

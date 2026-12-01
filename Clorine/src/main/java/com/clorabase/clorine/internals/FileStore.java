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
        if (externalBytes < 0L) {
            throw new IOException("External cache file size must not be negative");
        }
        externalDiskBytes = externalBytes;
        diskBytes = safeAdd(evictionIndex.initialize(maxDiskBytes), externalDiskBytes);
        evictIfRequired(maxDiskBytes, null, null);
    }

    /**
     * Updates the reserved size of a root-level file and evicts ordinary entries if needed.
     * Callers must serialize this with other disk mutations (DiskCoordinator's write lock).
     */
    public void updateExternalDiskBytes(long newExternalBytes, long maxDiskBytes,
                                        EvictionListener listener) throws IOException {
        if (newExternalBytes < 0L) {
            throw new IOException("External cache file size must not be negative");
        }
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
        long completeSize = EntryFileIO.completeFileSize(keyBytes, payloadLength);
        if (completeSize > maxDiskBytes) {
            throw new IOException("Entry exceeds configured disk capacity");
        }

        long previousSize = knownPreviousSize >= 0L ? knownPreviousSize : target.length();
        entryFileIO.write(target, keyBytes, payload, payloadLength);
        // The temporary file's write already updates mtime; atomic rename preserves it.
        diskBytes = safeAdd(Math.max(0L, diskBytes - previousSize), completeSize);
        if (diskBytes > maxDiskBytes) {
            evictionIndex.updateAfterWrite(target);
        } else if (evictionIndex.hasWindow()) {
            // Once a mutation leaves the cache below capacity, discard the old window so
            // ordinary writes return to the no-stat fast path until eviction is needed again.
            evictionIndex.clear();
        }
        evictIfRequired(maxDiskBytes, target, listener);
        return completeSize;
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

    public void clearEntries() throws IOException {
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
            if (evictionIndex.hasCandidates()) {
                evictionIndex.refill(diskBytes - maxDiskBytes);
            }
            if (evictionIndex.hasCandidates()) {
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
            // Removed candidates shift the next entry into the same index. A candidate may have
            // been concurrently removed by a read refresh, in which case retry this index too.
        }
    }

    /**
     * @return true when the candidate window became untrustworthy and must be rescanned.
     */
    private boolean evictCandidate(DiskEvictionIndex.Candidate candidate, EvictionListener listener) throws IOException {
        DiskEvictionIndex.EvictionResult result = evictionIndex.evictCandidate(candidate, listener != null, evictionAction);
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
    }
}

package com.clorabase.clorine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;


import java.io.File;
import java.nio.file.Files;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.zip.CRC32;

import static org.junit.jupiter.api.Assertions.*;

import com.clorabase.clorine.internals.DiskEvictionIndex;
import com.clorabase.clorine.internals.EntryFileIO;
import com.clorabase.clorine.internals.FileStore;
import com.clorabase.clorine.codecs.Utf8Codec;

class FileStoreTest {
    @TempDir
    File temporaryRoot;

    @Test
    void writesExactHeaderPayloadAndChecksum() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        String key = "user/雪";
        byte[] payload = new byte[]{1, 2, 3, 4};
        store.write(key, payload, 1024 * 1024);

        File file = store.fileForKey(key);
        byte[] bytes = Files.readAllBytes(file.toPath());
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        assertEquals(0x43, bytes[0] & 0xFF);
        assertEquals(1, intLE(bytes, 1));
        assertEquals(keyBytes.length, intLE(bytes, 5));
        assertArrayEquals(keyBytes, slice(bytes, 9, 9 + keyBytes.length));
        int payloadSizeOffset = 9 + keyBytes.length;
        assertEquals(payload.length, intLE(bytes, payloadSizeOffset));
        int payloadOffset = payloadSizeOffset + 4;
        assertArrayEquals(payload, slice(bytes, payloadOffset, payloadOffset + payload.length));
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, bytes.length - 4);
        assertEquals((int) crc.getValue(), intLE(bytes, bytes.length - 4));
        assertEquals(bytes.length, 17 + keyBytes.length + payload.length);
        assertArrayEquals(payload, store.readPayload(key));
    }

    @Test
    void writesOnlyThePopulatedSliceOfTransferredPayloadBuffer() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        String key = "owned-buffer-slice";
        byte[] keyBytes = Utf8Codec.encodeCacheKey(key);
        byte[] backingBuffer = new byte[]{11, 22, 33, 99, 98, 97, 96};
        File file = store.fileForKey(keyBytes);

        store.write(file, keyBytes, backingBuffer, 3, 1024 * 1024, 0L, null);

        EntryFileIO.PayloadBuffer read = store.readPayloadBuffer(file, key);
        assertNotNull(read);
        assertEquals(3, read.length);
        assertArrayEquals(new byte[]{11, 22, 33}, Arrays.copyOfRange(read.data, read.offset, read.offset + read.length));
    }

    @Test
    void readPayloadBufferReturnsValidatedPayloadSlice() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        String key = "slice/雪";
        byte[] payload = new byte[]{9, 8, 7, 6, 5};
        store.write(key, payload, 1024 * 1024);

        EntryFileIO.PayloadBuffer buffer = store.readPayloadBuffer(store.fileForKey(key), key);
        assertNotNull(buffer);
        assertTrue(buffer.offset > 0);
        assertEquals(payload.length, buffer.length);
        assertArrayEquals(payload, Arrays.copyOfRange(buffer.data, buffer.offset, buffer.offset + buffer.length));
    }

    @Test
    void readsEntriesAcrossBufferedSmallAndLargeStreamingPaths() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        byte[] smallPayload = new byte[12 * 1024];
        byte[] largePayload = new byte[300 * 1024];
        Arrays.fill(smallPayload, (byte) 0x31);
        Arrays.fill(largePayload, (byte) 0x72);
        store.write("small-over-buffer", smallPayload, 1024 * 1024);
        store.write("large-stream", largePayload, 1024 * 1024);

        EntryFileIO.PayloadBuffer small = store.readPayloadBuffer(store.fileForKey("small-over-buffer"), "small-over-buffer");
        assertNotNull(small);
        assertArrayEquals(smallPayload, Arrays.copyOfRange(small.data, small.offset, small.offset + small.length));

        EntryFileIO.PayloadBuffer large = store.readPayloadBuffer(store.fileForKey("large-stream"), "large-stream");
        assertNotNull(large);
        assertArrayEquals(largePayload, Arrays.copyOfRange(large.data, large.offset, large.offset + large.length));
        assertNull(store.readPayloadBuffer(store.fileForKey("missing-entry"), "missing-entry"));
    }

    @Test
    void largeStreamingReadDeletesInvalidFileAfterClosingHandle() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        byte[] payload = new byte[300 * 1024];
        Arrays.fill(payload, (byte) 0x45);
        store.write("large-trailing", payload, 1024 * 1024);
        File file = store.fileForKey("large-trailing");
        Files.write(file.toPath(), new byte[]{0x01}, java.nio.file.StandardOpenOption.APPEND);

        assertNull(store.readPayloadBuffer(file, "large-trailing"));
        assertFalse(file.exists());
    }

    @Test
    void reusesBoundedReadBufferForSmallEntries() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        byte[] firstPayload = new byte[1024];
        byte[] secondPayload = new byte[2048];
        Arrays.fill(firstPayload, (byte) 0x2A);
        Arrays.fill(secondPayload, (byte) 0x5B);
        store.write("read-buffer-first", firstPayload, 1024 * 1024);
        store.write("read-buffer-second", secondPayload, 1024 * 1024);

        EntryFileIO.PayloadBuffer first = store.readPayloadBuffer(store.fileForKey("read-buffer-first"), "read-buffer-first");
        assert first != null;
        assertArrayEquals(firstPayload, Arrays.copyOfRange(first.data, first.offset, first.offset + first.length));
        EntryFileIO.PayloadBuffer second = store.readPayloadBuffer(store.fileForKey("read-buffer-second"), "read-buffer-second");

        assert second != null;
        assertSame(first.data, second.data);
        assertArrayEquals(secondPayload, Arrays.copyOfRange(second.data, second.offset, second.offset + second.length));
    }

    @Test
    void knownPreviousSizeAndFileDeletePreserveDiskUsageAccounting() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        store.initializeDiskUsage(52L);
        byte[] keyA = "a".getBytes(StandardCharsets.UTF_8);
        byte[] keyB = "b".getBytes(StandardCharsets.UTF_8);
        File fileA = store.fileForKey(keyA);
        File fileB = store.fileForKey(keyB);
        assertEquals(26L, store.write(fileA, keyA, new byte[8], 52L, 0L, null));
        assertEquals(26L, store.write(fileB, keyB, new byte[8], 52L, 0L, null));

        assertTrue(fileA.setLastModified(1L));
        assertTrue(fileB.setLastModified(2L));
        final List<String> evictedKeys = new ArrayList<String>();
        store.write(fileA, keyA, new byte[12], 52L, 26L, new FileStore.EvictionListener() {
            @Override
            public void onEvicted(File file, String embeddedKey) {
                evictedKeys.add(embeddedKey);
            }
        });
        assertEquals(List.of("b"), evictedKeys);
        assertFalse(fileB.exists());
        assertEquals(30L, fileA.length());

        store.delete(fileA);
        store.delete(fileA); // Missing-file deletion remains idempotent.
        assertFalse(fileA.exists());
        assertFalse(store.fileForKey("c").exists());
        store.write("c", new byte[8], 52L);
        assertTrue(store.fileForKey("c").isFile());
    }

    @Test
    void readRefreshTimestampIsThrottledInMemory() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        String key = "refresh";
        store.write(key, new byte[]{1}, 1024 * 1024);
        File file = store.fileForKey(key);
        assertTrue(file.setLastModified(1L));

        long refreshed = store.refreshReadTime(file, 0L);
        assertTrue(refreshed > 1L);
        assertTrue(file.setLastModified(1L));
        assertEquals(refreshed, store.refreshReadTime(file, refreshed));
        assertEquals(1L, file.lastModified());
    }

    @Test
    void maintainsUsageAcrossReplacementAndReportsEvictedKey() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        store.initializeDiskUsage(52L);
        store.write("a", new byte[8], 52L);
        store.write("b", new byte[8], 52L);

        File a = store.fileForKey("a");
        File b = store.fileForKey("b");
        assertEquals(52L, a.length() + b.length());
        assertTrue(a.setLastModified(1L));
        assertTrue(b.setLastModified(2L));

        final List<String> evictedKeys = new ArrayList<String>();
        store.write("a", new byte[12], 52L, new FileStore.EvictionListener() {
            @Override
            public void onEvicted(File file, String embeddedKey) {
                evictedKeys.add(embeddedKey);
            }
        });

        assertEquals(List.of("b"), evictedKeys);
        assertFalse(b.exists());
        assertTrue(a.isFile());
        assertEquals(30L, a.length());

        store.delete("a");
        store.write("c", new byte[8], 52L);
        assertTrue(store.fileForKey("c").isFile());
    }

    @Test
    void startupEvictionCoversVariableSizedByteDeficitInOldestOrder() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        File entries = new File(temporaryRoot, "entries");
        final int entryCount = 300;
        final int expectedVictims = 140;
        long totalBytes = 0L;
        long requiredBytes = 0L;

        for (int i = 0; i < entryCount; i++) {
            int length = 128 + (i % 17);
            File file = new File(entries, numberedKey("variable-", i) + ".clor");
            Files.write(file.toPath(), new byte[length]);
            assertTrue(file.setLastModified(1_000_000L + i * 1_000L));
            totalBytes += length;
            if (i < expectedVictims) {
                requiredBytes += length;
            }
        }

        store.initializeDiskUsage(totalBytes - requiredBytes);

        for (int i = 0; i < expectedVictims; i++) {
            assertFalse(new File(entries, numberedKey("variable-", i) + ".clor").exists());
        }
        for (int i = expectedVictims; i < entryCount; i++) {
            assertTrue(new File(entries, numberedKey("variable-", i) + ".clor").isFile());
        }
    }

    @Test
    void boundedEvictionWindowPreservesLruAcrossSteadyStateWrites() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        final int initialEntries = 500;
        final int additionalWrites = 300;
        byte[] payload = new byte[1024];
        long capacity = initialEntries * FileStore.completeFileSize("entry-0000", payload.length);
        store.initializeDiskUsage(capacity);

        for (int i = 0; i < initialEntries; i++) {
            String key = numberedKey("entry-", i);
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            File file = store.fileForKey(keyBytes);
            store.write(file, keyBytes, payload, capacity, 0L, null);
            assertTrue(file.setLastModified(1_000_000L + i * 1_000L));
        }

        final List<String> evictedKeys = new ArrayList<String>();
        FileStore.EvictionListener listener = new FileStore.EvictionListener() {
            @Override
            public void onEvicted(File file, String embeddedKey) {
                evictedKeys.add(embeddedKey);
            }
        };
        for (int i = 0; i < additionalWrites; i++) {
            String key = numberedKey("extra-", i);
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            store.write(store.fileForKey(keyBytes), keyBytes, payload, capacity, 0L, listener);
        }

        List<String> expected = new ArrayList<String>();
        for (int i = 0; i < additionalWrites; i++) {
            expected.add(numberedKey("entry-", i));
        }
        assertEquals(expected, evictedKeys);
        assertFalse(store.fileForKey(numberedKey("entry-", 0)).exists());
        assertTrue(store.fileForKey(numberedKey("entry-", additionalWrites)).isFile());
        assertEquals(initialEntries, countEntryFiles(temporaryRoot));
        assertTrue(totalEntryBytes(temporaryRoot) <= capacity);
    }

    @Test
    void recentlyRefreshedEvictionCandidateIsSkipped() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        final int initialEntries = 150;
        byte[] payload = new byte[128];
        long capacity = initialEntries * FileStore.completeFileSize("entry-0000", payload.length);
        store.initializeDiskUsage(capacity);
        for (int i = 0; i < initialEntries; i++) {
            String key = numberedKey("entry-", i);
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            File file = store.fileForKey(keyBytes);
            store.write(file, keyBytes, payload, capacity, 0L, null);
            assertTrue(file.setLastModified(1_000_000L + i * 1_000L));
        }

        final List<String> evicted = new ArrayList<String>();
        FileStore.EvictionListener listener = new FileStore.EvictionListener() {
            @Override
            public void onEvicted(File file, String embeddedKey) {
                evicted.add(embeddedKey);
            }
        };
        writeNumberedEntry(store, 0, payload, capacity, listener);
        assertEquals(numberedKey("entry-", 0), evicted.getFirst());

        File refreshed = store.fileForKey(numberedKey("entry-", 1));
        assertTrue(store.refreshReadTime(refreshed, 0L) > 0L);
        writeNumberedEntry(store, 1, payload, capacity, listener);

        assertEquals(numberedKey("entry-", 2), evicted.get(1));
        assertTrue(refreshed.isFile());
    }

    @Test
    void backwardTimestampInvalidatesWindowAndRescansOldestEntry() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        final int initialEntries = 150;
        byte[] payload = new byte[128];
        long capacity = initialEntries * FileStore.completeFileSize("entry-0000", payload.length);
        store.initializeDiskUsage(capacity);
        for (int i = 0; i < initialEntries; i++) {
            String key = numberedKey("entry-", i);
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            File file = store.fileForKey(keyBytes);
            store.write(file, keyBytes, payload, capacity, 0L, null);
            assertTrue(file.setLastModified(1_000_000L + i * 1_000L));
        }

        final List<String> evicted = new ArrayList<String>();
        FileStore.EvictionListener listener = new FileStore.EvictionListener() {
            @Override
            public void onEvicted(File file, String embeddedKey) {
                evicted.add(embeddedKey);
            }
        };
        writeNumberedEntry(store, 0, payload, capacity, listener);
        assertEquals(numberedKey("entry-", 0), evicted.getFirst());

        File movedBackwards = store.fileForKey(numberedKey("entry-", 1));
        assertTrue(movedBackwards.setLastModified(1L));
        writeNumberedEntry(store, 1, payload, capacity, listener);

        assertEquals(numberedKey("entry-", 1), evicted.get(1));
    }

    @Test
    void boundedWindowPreservesFileNameTieBreakForEqualTimestamps() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        final int initialEntries = 150;
        byte[] payload = new byte[128];
        long capacity = initialEntries * FileStore.completeFileSize("entry-0000", payload.length);
        store.initializeDiskUsage(capacity);
        List<String> keys = new ArrayList<String>();
        for (int i = 0; i < initialEntries; i++) {
            String key = numberedKey("entry-", i);
            keys.add(key);
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            File file = store.fileForKey(keyBytes);
            store.write(file, keyBytes, payload, capacity, 0L, null);
            assertTrue(file.setLastModified(1_000_000L));
        }
        keys.sort(Comparator.comparing(s -> store.fileForKey(s).getName()));

        final List<String> evicted = new ArrayList<String>();
        writeNumberedEntry(store, 0, payload, capacity, new FileStore.EvictionListener() {
            @Override
            public void onEvicted(File file, String embeddedKey) {
                evicted.add(embeddedKey);
            }
        });

        assertEquals(keys.getFirst(), evicted.getFirst());
    }

    @Test
    void startupRecoveryCountsOnlyRegularClorFilesAndEvictsOldest() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        File entries = new File(temporaryRoot, "entries");
        File oldest = new File(entries, "oldest.clor");
        File middle = new File(entries, "middle.clor");
        File newest = new File(entries, "newest.clor");
        byte[] contents = new byte[100];
        Files.write(oldest.toPath(), contents);
        Files.write(middle.toPath(), contents);
        Files.write(newest.toPath(), contents);
        assertTrue(oldest.setLastModified(1_000_000L));
        assertTrue(middle.setLastModified(2_000_000L));
        assertTrue(newest.setLastModified(3_000_000L));

        File unrelated = new File(entries, "metadata.bin");
        Files.write(unrelated.toPath(), new byte[500]);
        File directoryEntry = new File(entries, "directory.clor");
        assertTrue(directoryEntry.mkdir());
        Files.write(new File(directoryEntry, "keep.txt").toPath(), new byte[]{1});

        store.initializeDiskUsage(200L);

        assertFalse(oldest.exists());
        assertTrue(middle.isFile());
        assertTrue(newest.isFile());
        assertTrue(unrelated.isFile());
        assertTrue(directoryEntry.isDirectory());
    }

    @Test
    void clearEntriesLeavesNonEntriesAndResetsDiskUsage() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        byte[] payload = new byte[]{1, 2, 3, 4};
        store.write("clear-me", payload, 1024L);

        File entries = new File(temporaryRoot, "entries");
        File unrelated = new File(entries, "metadata.bin");
        Files.write(unrelated.toPath(), new byte[]{9, 8, 7});
        File directoryEntry = new File(entries, "directory.clor");
        assertTrue(directoryEntry.mkdir());

        store.clearEntries();

        assertFalse(store.fileForKey("clear-me").exists());
        assertTrue(unrelated.isFile());
        assertTrue(directoryEntry.isDirectory());
        store.write("after-clear", payload, FileStore.completeFileSize("after-clear", payload.length));
        assertTrue(store.fileForKey("after-clear").isFile());
    }

    @Test
    void clearEntriesDiscardsPreviouslyCachedEvictionCandidates() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        final int initialEntries = 150;
        byte[] payload = new byte[128];
        long capacity = initialEntries * FileStore.completeFileSize("entry-0000", payload.length);
        store.initializeDiskUsage(capacity);
        for (int i = 0; i < initialEntries; i++) {
            String key = numberedKey("entry-", i);
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            File file = store.fileForKey(keyBytes);
            store.write(file, keyBytes, payload, capacity, 0L, null);
            assertTrue(file.setLastModified(1_000_000L + i * 1_000L));
        }
        writeNumberedEntry(store, 0, payload, capacity, null);
        store.clearEntries();
        assertEquals(0, countEntryFiles(temporaryRoot));

        store.write("after-clear", payload, capacity);
        assertTrue(store.fileForKey("after-clear").isFile());
        assertEquals(1, countEntryFiles(temporaryRoot));
    }

    @Test
    void startupCapacityEnforcementExpandsWindowToCoverDeficit() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        final int initialEntries = 400;
        byte[] payload = new byte[128];
        long entrySize = FileStore.completeFileSize("entry-0000", payload.length);
        long originalCapacity = initialEntries * entrySize;
        store.initializeDiskUsage(originalCapacity);
        for (int i = 0; i < initialEntries; i++) {
            String key = numberedKey("entry-", i);
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            File file = store.fileForKey(keyBytes);
            store.write(file, keyBytes, payload, originalCapacity, 0L, null);
            assertTrue(file.setLastModified(1_000_000L + i * 1_000L));
        }

        long reducedCapacity = 50L * entrySize;
        store.initializeDiskUsage(reducedCapacity);

        assertEquals(50, countEntryFiles(temporaryRoot));
        assertTrue(totalEntryBytes(temporaryRoot) <= reducedCapacity);
        assertTrue(store.fileForKey(numberedKey("entry-", 399)).isFile());
        assertFalse(store.fileForKey(numberedKey("entry-", 0)).exists());
    }

    @Test
    void failedEvictionActionKeepsCandidateAvailableForRetry() throws Exception {
        File entries = new File(temporaryRoot, "entries");
        assertTrue(entries.mkdir());
        File oldest = new File(entries, "oldest.clor");
        File newest = new File(entries, "newest.clor");
        Files.write(oldest.toPath(), new byte[20]);
        Files.write(newest.toPath(), new byte[20]);
        assertTrue(oldest.setLastModified(1_000L));
        assertTrue(newest.setLastModified(2_000L));

        DiskEvictionIndex index = new DiskEvictionIndex(entries);
        assertEquals(40L, index.initialize(39L));
        DiskEvictionIndex.Candidate candidate = index.candidateAt(0);
        assert candidate != null;
        assertEquals(oldest, candidate.file());

        assertThrows(java.io.IOException.class, () -> index.evictCandidate(candidate, false, (file, length, captureKey) -> {
            throw new java.io.IOException("simulated delete failure");
        }));
        assertTrue(oldest.isFile());
        assertSame(candidate, index.candidateAt(0));

        DiskEvictionIndex.EvictionResult result = index.evictCandidate(candidate, false, new DiskEvictionIndex.EvictionAction() {
            @Override
            public String delete(File file, long length, boolean captureKey) throws java.io.IOException {
                Files.delete(file.toPath());
                return null;
            }
        });
        assertTrue(result.wasEvicted());
        assertEquals(oldest, result.file());
        assertFalse(oldest.exists());
        assertEquals(newest, Objects.requireNonNull(index.candidateAt(0)).file());
    }

    private static void writeNumberedEntry(FileStore store, int index, byte[] payload, long capacity, FileStore.EvictionListener listener) throws Exception {
        String key = numberedKey("extra-", index);
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        store.write(store.fileForKey(keyBytes), keyBytes, payload, capacity, 0L, listener);
    }

    private static String numberedKey(String prefix, int index) {
        return prefix + String.format(java.util.Locale.ROOT, "%04d", index);
    }

    private static int countEntryFiles(File root) {
        File entries = new File(root, "entries");
        File[] files = entries.listFiles();
        if (files == null) {
            return 0;
        }
        int count = 0;
        for (File file : files) {
            if (file.getName().endsWith(".clor")) {
                count++;
            }
        }
        return count;
    }

    private static long totalEntryBytes(File root) {
        File entries = new File(root, "entries");
        File[] files = entries.listFiles();
        if (files == null) {
            return 0L;
        }
        long total = 0L;
        for (File file : files) {
            if (file.getName().endsWith(".clor") && file.isFile()) {
                total += file.length();
            }
        }
        return total;
    }

    @Test
    void discardsChecksumInvalidFileAsMiss() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        store.write("broken", new byte[]{0}, 1024 * 1024);
        File file = store.fileForKey("broken");
        byte[] bytes = Files.readAllBytes(file.toPath());
        bytes[bytes.length - 1] ^= 0x01;
        Files.write(file.toPath(), bytes);
        assertNull(store.readPayload("broken"));
        assertFalse(file.exists());
    }

    @Test
    void verifiesEmbeddedKeyMatchesRequestedKey() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        store.write("source-key", new byte[]{0}, 1024 * 1024);
        File source = store.fileForKey("source-key");
        File wrongTarget = store.fileForKey("other-key");
        Files.copy(source.toPath(), wrongTarget.toPath());
        assertNull(store.readPayload("other-key"));
        assertFalse(wrongTarget.exists());
    }

    @Test
    void rejectsTruncatedUnsupportedVersionInvalidLengthAndTrailingBytes() throws Exception {
        FileStore store = new FileStore(temporaryRoot);

        store.write("truncated", new byte[]{0}, 1024 * 1024);
        File truncated = store.fileForKey("truncated");
        byte[] bytes = Files.readAllBytes(truncated.toPath());
        Files.write(truncated.toPath(), slice(bytes, 0, bytes.length - 1));
        assertNull(store.readPayload("truncated"));
        assertFalse(truncated.exists());

        store.write("version", new byte[]{0}, 1024 * 1024);
        File version = store.fileForKey("version");
        bytes = Files.readAllBytes(version.toPath());
        bytes[1] = 2;
        Files.write(version.toPath(), bytes);
        assertNull(store.readPayload("version"));
        assertFalse(version.exists());

        store.write("length", new byte[]{0}, 1024 * 1024);
        File invalidLength = store.fileForKey("length");
        bytes = Files.readAllBytes(invalidLength.toPath());
        bytes[5] = 0; // Embedded key length must be positive.
        Files.write(invalidLength.toPath(), bytes);
        assertNull(store.readPayload("length"));
        assertFalse(invalidLength.exists());

        store.write("trailing", new byte[]{0}, 1024 * 1024);
        File trailing = store.fileForKey("trailing");
        bytes = Files.readAllBytes(trailing.toPath());
        Files.write(trailing.toPath(), Arrays.copyOf(bytes, bytes.length + 1));
        assertNull(store.readPayload("trailing"));
        assertFalse(trailing.exists());
    }

    @Test
    void validEnvelopeWithMalformedPayloadIsDiscardedAsCacheMiss() throws Exception {
        FileStore store = new FileStore(temporaryRoot);
        store.write("bad-payload", new byte[]{0, 0}, 1024 * 1024);
        File invalidFile = store.fileForKey("bad-payload");

        Cache cache = Clorine.create(temporaryRoot, new CacheConfig());
        assertNull(cache.get("bad-payload", MinimalModel.class));
        assertFalse(invalidFile.exists());
        cache.close();
    }

    public static final class MinimalModel {
        public MinimalModel() {
        }


    }

    private static int intLE(byte[] bytes, int offset) {
        return (bytes[offset] & 0xFF) | ((bytes[offset + 1] & 0xFF) << 8) | ((bytes[offset + 2] & 0xFF) << 16) | ((bytes[offset + 3] & 0xFF) << 24);
    }

    private static byte[] slice(byte[] bytes, int start, int end) {
        byte[] result = new byte[end - start];
        System.arraycopy(bytes, start, result, 0, result.length);
        return result;
    }
}

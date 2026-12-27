package com.clorabase.clorine.internals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;

import static org.junit.jupiter.api.Assertions.*;

class DiskEvictionIndexTest {
    @TempDir
    File temporaryRoot;

    @Test
    void initializationUsesExistingWindowForStartupDeficitWithinWindow() throws Exception {
        File entries = createEntries("window-sized-deficit", 300, 256);
        long totalBytes = 300L * 256L;
        long requiredBytes = 50L * 256L;

        DiskEvictionIndex index = new DiskEvictionIndex(entries);
        assertEquals(totalBytes, index.initialize(totalBytes - requiredBytes));

        assertEquals(128, countCandidates(index));
        assertEquals("0000.clor", index.candidateAt(0).file().getName());
        assertEquals("0127.clor", index.candidateAt(127).file().getName());
        assertFalse(index.needsRefill());
    }

    @Test
    void initializationKeepsNormalWindowWhenNoStartupEvictionIsRequired() throws Exception {
        File entries = createEntries("normal-window", 300, 256);
        long totalBytes = 300L * 256L;

        DiskEvictionIndex index = new DiskEvictionIndex(entries);
        assertEquals(totalBytes, index.initialize(totalBytes));

        assertEquals(128, countCandidates(index));
        assertEquals("0000.clor", index.candidateAt(0).file().getName());
        assertEquals("0127.clor", index.candidateAt(127).file().getName());
        assertFalse(index.needsRefill());
    }


    @Test
    void initializedWindowServesFirstLaterCapacityOverflowWithoutRefill() throws Exception {
        File root = new File(temporaryRoot, "first-post-startup-overflow");
        File entries = createEntries("first-post-startup-overflow", 300, 256);
        long totalBytes = 300L * 256L;

        FileStore store = new FileStore(root);
        store.initializeDiskUsage(totalBytes);
        java.lang.reflect.Field indexField = FileStore.class.getDeclaredField("evictionIndex");
        indexField.setAccessible(true);
        DiskEvictionIndex index = (DiskEvictionIndex) indexField.get(store);
        assertFalse(index.needsRefill(), "startup should retain its already-discovered oldest window");

        File oldest = new File(entries, "0000.clor");
        File secondOldest = new File(entries, "0001.clor");
        store.write("new-entry", new byte[16], totalBytes, null);

        assertFalse(oldest.exists());
        assertTrue(secondOldest.isFile());
        assertTrue(store.entryExists("new-entry"));
        assertFalse(index.needsRefill());
    }

    @Test
    void initializationFallsBackToRefillWhenDeficitExceedsBoundedStartupWindow() throws Exception {
        File entries = createEntries("startup-window-fallback", 1_500, 128);
        long totalBytes = 1_500L * 128L;
        long requiredBytes = 1_200L * 128L;

        DiskEvictionIndex index = new DiskEvictionIndex(entries);
        assertEquals(totalBytes, index.initialize(totalBytes - requiredBytes));
        assertTrue(index.needsRefill());

        index.refill(requiredBytes);
        assertFalse(index.needsRefill());
        assertTrue(index.hasBulkWindow());
        assertTrue(countCandidates(index) >= 1_200);
        assertEquals("0000.clor", index.candidateAt(0).file().getName());
        assertEquals("1199.clor", index.candidateAt(1_199).file().getName());

        while (index.hasBulkWindow()) {
            assertTrue(index.evictCandidate(index.candidateAt(0), false,
                    (file, length, captureKey) -> null).wasEvicted());
        }
        assertFalse(index.hasBulkWindow());
    }

    @Test
    void trimmingCandidateWindowUpdatesCutoffToLastRetainedCandidate() throws Exception {
        File entries = createEntries("trim-window", 300, 256);
        long totalBytes = 300L * 256L;

        DiskEvictionIndex index = new DiskEvictionIndex(entries);
        index.initialize(totalBytes);
        for (int i = 0; i < 20; i++) {
            DiskEvictionIndex.Candidate candidate = index.candidateAt(0);
            assertNotNull(candidate);
            DiskEvictionIndex.EvictionResult result = index.evictCandidate(candidate, false,
                    (file, length, captureKey) -> null);
            assertTrue(result.wasEvicted());
        }
        index.trimToWindow();

        assertEquals(108, countCandidates(index));
        java.lang.reflect.Field cutoffField = DiskEvictionIndex.class.getDeclaredField("cutoff");
        cutoffField.setAccessible(true);
        assertSame(index.candidateAt(107), cutoffField.get(index));
    }

    @Test
    void frontEvictionsAdvanceHeadAndPreserveOrderAcrossCompaction() throws Exception {
        File entries = createEntries("head-cursor-compaction", 300, 256);
        long totalBytes = 300L * 256L;
        DiskEvictionIndex index = new DiskEvictionIndex(entries);
        index.initialize(totalBytes);

        for (int i = 0; i < 70; i++) {
            DiskEvictionIndex.Candidate candidate = index.candidateAt(0);
            assertNotNull(candidate);
            assertEquals(String.format(java.util.Locale.ROOT, "%04d.clor", i),
                    candidate.file().getName());
            assertTrue(index.evictCandidate(candidate, false, (file, length, captureKey) -> null).wasEvicted());
        }

        assertEquals("0070.clor", index.candidateAt(0).file().getName());
        assertEquals("0127.clor", index.candidateAt(57).file().getName());
        assertNull(index.candidateAt(58));
        assertTrue(index.hasWindow());

        index.trimToWindow();
        assertEquals("0070.clor", index.candidateAt(0).file().getName());
        assertEquals("0127.clor", index.candidateAt(57).file().getName());
    }

    @Test
    void nonHeadRemovalPreservesLogicalOrderingAfterHeadAdvances() throws Exception {
        File entries = createEntries("head-cursor-non-head-removal", 300, 256);
        long totalBytes = 300L * 256L;
        DiskEvictionIndex index = new DiskEvictionIndex(entries);
        index.initialize(totalBytes);

        for (int i = 0; i < 10; i++) {
            assertTrue(index.evictCandidate(index.candidateAt(0), false,
                    (file, length, captureKey) -> null).wasEvicted());
        }
        DiskEvictionIndex.Candidate skipped = index.candidateAt(5);
        assertEquals("0015.clor", skipped.file().getName());
        assertTrue(index.evictCandidate(skipped, false,
                (file, length, captureKey) -> null).wasEvicted());

        assertEquals("0010.clor", index.candidateAt(0).file().getName());
        assertEquals("0014.clor", index.candidateAt(4).file().getName());
        assertEquals("0016.clor", index.candidateAt(5).file().getName());
        assertEquals("0127.clor", index.candidateAt(116).file().getName());
        assertNull(index.candidateAt(117));
    }

    @Test
    void writeAndReadRefreshesKeepSortedWindowAfterHeadAdvances() throws Exception {
        File entries = createEntries("head-cursor-reordering", 300, 256);
        long totalBytes = 300L * 256L;
        long baseTime = System.currentTimeMillis() + 10_000L;
        for (int i = 0; i < 300; i++) {
            File file = new File(entries, String.format(java.util.Locale.ROOT, "%04d.clor", i));
            assertTrue(file.setLastModified(baseTime + (long) i * 2_000L));
        }

        DiskEvictionIndex index = new DiskEvictionIndex(entries);
        index.initialize(totalBytes);
        for (int i = 0; i < 10; i++) {
            assertTrue(index.evictCandidate(index.candidateAt(0), false,
                    (file, length, captureKey) -> null).wasEvicted());
        }

        File newlyOlderFile = new File(entries, "0250.clor");
        assertTrue(newlyOlderFile.setLastModified(baseTime + 21_000L));
        index.updateAfterWrite(newlyOlderFile);
        assertEquals("0010.clor", index.candidateAt(0).file().getName());
        assertEquals("0250.clor", index.candidateAt(1).file().getName());
        assertEquals("0011.clor", index.candidateAt(2).file().getName());

        File refreshedFile = new File(entries, "0012.clor");
        index.markRecentlyUsed(refreshedFile, refreshedFile.lastModified() + 1_000L);
        assertEquals("0011.clor", index.candidateAt(2).file().getName());
        assertEquals("0013.clor", index.candidateAt(3).file().getName());

        File deletedFile = new File(entries, "0014.clor");
        index.remove(deletedFile);
        assertEquals("0013.clor", index.candidateAt(3).file().getName());
        assertEquals("0015.clor", index.candidateAt(4).file().getName());
    }

    @Test
    void suspendedProtectedCandidateCanBeRestoredAfterBulkFrontEvictions() throws Exception {
        File entries = createEntries("head-cursor-protected-candidate", 300, 256);
        long totalBytes = 300L * 256L;
        DiskEvictionIndex index = new DiskEvictionIndex(entries);
        index.initialize(totalBytes);

        DiskEvictionIndex.Candidate protectedCandidate = index.suspendOldestCandidate(
                new File(entries, "0000.clor"));
        assertNotNull(protectedCandidate);
        assertEquals("0001.clor", index.candidateAt(0).file().getName());

        for (int i = 1; i <= 70; i++) {
            DiskEvictionIndex.Candidate candidate = index.candidateAt(0);
            assertNotNull(candidate);
            assertEquals(String.format(java.util.Locale.ROOT, "%04d.clor", i),
                    candidate.file().getName());
            assertTrue(index.evictCandidate(candidate, false,
                    (file, length, captureKey) -> null).wasEvicted());
        }

        index.restoreCandidate(protectedCandidate);
        assertEquals("0000.clor", index.candidateAt(0).file().getName());
        assertEquals("0071.clor", index.candidateAt(1).file().getName());
        assertEquals("0127.clor", index.candidateAt(57).file().getName());
    }

    @Test
    void startupCapacityRepairEvictsExactOldestEntriesAcrossMultipleWindows() throws Exception {
        File root = new File(temporaryRoot, "file-store-multi-window");
        File entries = createEntries("file-store-multi-window", 300, 256);
        long totalBytes = 300L * 256L;
        long maxDiskBytes = totalBytes - 200L * 256L;

        FileStore store = new FileStore(root);
        assertTrue(store.initializeDiskUsageAndCheckEntries(maxDiskBytes, 0L));

        for (int i = 0; i < 200; i++) {
            assertFalse(new File(entries, String.format(java.util.Locale.ROOT, "%04d.clor", i)).exists(),
                    "oldest entry should have been evicted: " + i);
        }
        for (int i = 200; i < 300; i++) {
            assertTrue(new File(entries, String.format(java.util.Locale.ROOT, "%04d.clor", i)).isFile(),
                    "newest entry should remain: " + i);
        }
        assertEquals(100, entries.listFiles().length);
        assertTrue(store.entryExists(new File(entries, "0299.clor")));
        assertFalse(store.entryExists(new File(entries, "0000.clor")));
    }

    @Test
    void bulkCapacityRepairKeepsWriteProtectedOldestEntryAndEvictsNextOldestFiles() throws Exception {
        File root = new File(temporaryRoot, "file-store-protected-bulk-window");
        File entries = createEntries("file-store-protected-bulk-window", 600, 256);
        long totalBytes = 600L * 256L;
        long baseTime = System.currentTimeMillis() + 10_000L;
        for (int i = 0; i < 600; i++) {
            File file = new File(entries, String.format(java.util.Locale.ROOT, "%04d.clor", i));
            assertTrue(file.setLastModified(baseTime + (long) i * 2_000L));
        }

        FileStore store = new FileStore(root);
        store.initializeDiskUsage(totalBytes);
        File protectedFile = new File(entries, "0000.clor");
        long maxDiskBytes = totalBytes - 350L * 256L;
        store.enforceDiskCapacity(maxDiskBytes, protectedFile, null);

        assertTrue(protectedFile.isFile(), "the current write target must not be evicted");
        for (int i = 1; i <= 350; i++) {
            assertFalse(new File(entries, String.format(java.util.Locale.ROOT, "%04d.clor", i)).exists(),
                    "the next-oldest unprotected entry should be evicted: " + i);
        }
        for (int i = 351; i < 600; i++) {
            assertTrue(new File(entries, String.format(java.util.Locale.ROOT, "%04d.clor", i)).isFile(),
                    "newer entries should remain: " + i);
        }
        assertEquals(250, entries.listFiles().length);
    }

    private File createEntries(String name, int count, int fileSize) throws Exception {
        File entries = new File(new File(temporaryRoot, name), "entries");
        assertTrue(entries.mkdirs());
        byte[] data = new byte[fileSize];
        for (int i = 0; i < count; i++) {
            File file = new File(entries, String.format(java.util.Locale.ROOT, "%04d.clor", i));
            Files.write(file.toPath(), data);
            assertTrue(file.setLastModified(1_600_000_000_000L + (long) i * 2_000L));
        }
        return entries;
    }

    private static int countCandidates(DiskEvictionIndex index) {
        int count = 0;
        while (index.candidateAt(count) != null) {
            count++;
        }
        return count;
    }
}

package com.clorabase.clorine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.util.concurrent.Future;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class ClorineCacheTest {
    @TempDir
    File temporaryRoot;

    @Test
    void persistsReopensAndPromotesDiskValues() throws Exception {
        File directory = new File(temporaryRoot, "cache");
        Cache cache = Clorine.create(directory);
        User user = new User("Ada", 37);
        cache.put("user:1", user);
        cache.flushAsync().get();
        cache.close();

        Cache reopened = Clorine.create(directory);
        User restored = reopened.get("user:1", User.class);
        assertNotNull(restored);
        assertEquals("Ada", restored.name);
        assertEquals(37, restored.age);
        assertSame(restored, reopened.get("user:1", User.class));
        reopened.close();
    }

    @Test
    void synchronousL2GetObservesAnEarlierPendingWrite() throws Exception {
        Cache cache = Clorine.create(new File(temporaryRoot, "pending-write-get"),
                new CacheConfig(1, 4096));
        cache.put("hot", new LargeTiny(1));
        cache.flushAsync().get();

        cache.put("hot", new LargeTiny(2));
        assertEquals(2, cache.get("hot", LargeTiny.class).v);
        cache.flushAsync().get();
        cache.close();
    }

    @Test
    void coalescesQueuedWritesForTheSameKeyAndPersistsLatestValue() throws Exception {
        File directory = new File(temporaryRoot, "coalesced-writes");
        Cache cache = Clorine.create(directory, new CacheConfig(1, 1024));
        for (int i = 0; i < 64; i++) {
            cache.put("hot", new LargeTiny(i));
        }
        cache.flushAsync().get();
        cache.close();

        Cache reopened = Clorine.create(directory, new CacheConfig(1, 1024));
        assertEquals(63, reopened.get("hot", LargeTiny.class).v);
        reopened.close();
    }

    @Test
    void queuedDiskReadPreventsAnEarlierWriteFromBeingCoalesced() throws Exception {
        Cache cache = Clorine.create(new File(temporaryRoot, "read-write-barrier"),
                new CacheConfig(1, 1024));
        cache.put("hot", new LargeTiny(1));
        Future<LargeTiny> readBeforeSecondWrite = cache.getAsync("hot", LargeTiny.class);
        cache.put("hot", new LargeTiny(2));

        // The read is ordered after write #1 and before write #2 on the disk worker.
        assertEquals(1, readBeforeSecondWrite.get().v);
        cache.flushAsync().get();
        assertEquals(2, cache.get("hot", LargeTiny.class).v);
        cache.close();
    }

    @Test
    void flushBarrierSeparatesWriteCoalescingEpochs() throws Exception {
        File directory = new File(temporaryRoot, "flush-write-barrier");
        Cache cache = Clorine.create(directory, new CacheConfig(1, 1024));
        cache.put("hot", new LargeTiny(1));
        Future<Void> firstFlush = cache.flushAsync();
        cache.put("hot", new LargeTiny(2));
        firstFlush.get();
        cache.flushAsync().get();
        cache.close();

        Cache reopened = Clorine.create(directory, new CacheConfig(1, 1024));
        assertEquals(2, reopened.get("hot", LargeTiny.class).v);
        reopened.close();
    }

    @Test
    void supportsAsyncGetRemoveClearFlushAndClose() throws Exception {
        Cache cache = Clorine.create(new File(temporaryRoot, "ops"));
        cache.put("one", new User("one", 1));
        Future<Void> flush = cache.flushAsync();
        flush.get();
        assertEquals("one", cache.getAsync("one", User.class).get().name);
        cache.remove("one");
        assertNull(cache.get("one", User.class));

        cache.put("pending-remove", new User("stale", 3));
        cache.remove("pending-remove"); // The earlier queued write must not recreate it.
        cache.put("pending-clear", new User("stale", 4));
        cache.clear(); // The earlier queued write must be deleted by the clear barrier.
        assertNull(cache.get("pending-clear", User.class));
        cache.put("after-clear", new User("new", 5));
        cache.flushAsync().get();
        assertEquals("new", cache.get("after-clear", User.class).name);
        assertNull(cache.get("pending-remove", User.class));
        assertNull(cache.get("pending-clear", User.class));
        cache.close();
        assertThrows(CacheException.class, () -> cache.get("one", User.class));
    }

    @Test
    void replacesExistingValueAndEnforcesLiveKeyType() throws Exception {
        File directory = new File(temporaryRoot, "replace");
        Cache cache = Clorine.create(directory);
        cache.put("same-key", new User("before", 1));
        cache.flushAsync().get();
        cache.put("same-key", new User("after", 2));
        cache.flushAsync().get();
        assertEquals("after", cache.get("same-key", User.class).name);
        assertThrows(CacheException.class, () -> cache.get("same-key", Tiny.class));
        cache.close();

        Cache reopened = Clorine.create(directory);
        assertEquals("after", reopened.get("same-key", User.class).name);
        reopened.close();
    }

    @Test
    void startupRemovesStaleTemporaryFilesAndEnforcesDiskCapacity() throws Exception {
        File directory = new File(temporaryRoot, "startup-recovery");
        Cache initial = Clorine.create(directory, new CacheConfig(1, 3));
        initial.put("a", new SizedTiny(1, 700));
        initial.put("b", new SizedTiny(2, 700));
        initial.flushAsync().get();
        initial.close();

        File aFile = cacheFile(directory, "a");
        File bFile = cacheFile(directory, "b");
        assertTrue(aFile.setLastModified(1L));
        assertTrue(bFile.setLastModified(2L));
        File stale = new File(new File(directory, "temporary"), "stale.tmp");
        assertTrue(stale.createNewFile());

        Cache cache = Clorine.create(directory, new CacheConfig(1, 1));
        assertFalse(stale.exists());
        assertFalse(aFile.exists());
        assertTrue(bFile.exists());
        assertEquals(2, cache.get("b", SizedTiny.class).v);
        cache.close();
    }

    @Test
    void respectsLayerCapacitiesAndKeepsMemoryOnlyValues() throws Exception {
        File directory = new File(temporaryRoot, "memory-only");
        Cache cache = Clorine.create(directory, new CacheConfig(1024, 1));
        String memoryName = "memory" + repeat('x', 2048);
        cache.put("k", new User(memoryName, 9));
        cache.flushAsync().get();
        assertEquals(memoryName, cache.get("k", User.class).name);
        assertEquals(0, clorFiles(directory).length);
        cache.close();
    }

    @Test
    void rejectsEntryThatFitsNeitherLayerWithoutReplacingPriorValue() {
        Cache cache = Clorine.create(new File(temporaryRoot, "capacity"),
                new CacheConfig(1, 1));
        cache.put("k", new User("old", 1));
        assertThrows(CacheException.class,
                () -> cache.put("k", new User(repeat('x', 2048), 2)));
        assertEquals("old", cache.get("k", User.class).name);
        cache.close();
    }

    @Test
    void flushReportsAcceptedAsynchronousWriteFailures() throws Exception {
        File directory = new File(temporaryRoot, "async-failure");
        File entries = new File(directory, "entries");
        assertTrue(entries.mkdirs());
        File targetDirectory = cacheFile(directory, "blocked");
        assertTrue(targetDirectory.mkdir());

        Cache cache = Clorine.create(directory, new CacheConfig(1024, 4096));
        cache.put("blocked", new Tiny(7));
        ExecutionException failure = assertThrows(ExecutionException.class,
                () -> cache.flushAsync().get());
        assertTrue(failure.getCause() instanceof CacheException);
        cache.close();
    }

    @Test
    void failedDiskReplacementDoesNotRediscoverPreviousFile() throws Exception {
        File directory = new File(temporaryRoot, "failed-replacement");
        Cache cache = Clorine.create(directory, new CacheConfig(1, 4096));
        cache.put("key", new LargeTiny(1));
        cache.flushAsync().get();
        File originalFile = cacheFile(directory, "key");
        assertTrue(originalFile.isFile());

        File temporaryDirectory = new File(directory, "temporary");
        File movedTemporaryDirectory = new File(directory, "temporary-old");
        assertTrue(temporaryDirectory.renameTo(movedTemporaryDirectory));
        assertTrue(new File(directory, "temporary").createNewFile());

        cache.put("key", new LargeTiny(2));
        assertThrows(ExecutionException.class, () -> cache.flushAsync().get());
        assertTrue(originalFile.isFile()); // Failed replacement must preserve the old file.
        assertNull(cache.get("key", LargeTiny.class)); // But the old version must remain hidden.
        cache.close();
    }

    @Test
    void removeFailureIsReportedAndRemovedValueStaysHidden() throws Exception {
        File directory = new File(temporaryRoot, "remove-failure");
        File entries = new File(directory, "entries");
        assertTrue(entries.mkdirs());
        File targetDirectory = cacheFile(directory, "blocked-remove");
        assertTrue(targetDirectory.mkdir());
        assertTrue(new File(targetDirectory, "child").createNewFile());

        Cache cache = Clorine.create(directory);
        cache.remove("blocked-remove");
        assertNull(cache.get("blocked-remove", Tiny.class));
        ExecutionException failure = assertThrows(ExecutionException.class,
                () -> cache.flushAsync().get());
        assertTrue(failure.getCause() instanceof CacheException);
        assertTrue(targetDirectory.exists());
        cache.close();
    }

    @Test
    void acceptsMaximumKeyAndRejectsLongerUtf8Keys() {
        Cache cache = Clorine.create(new File(temporaryRoot, "key-limits"));
        String maximum = repeat('k', 1024);
        cache.put(maximum, new Tiny(1));
        assertEquals(1, cache.get(maximum, Tiny.class).v);
        assertThrows(CacheException.class,
                () -> cache.put(repeat('k', 1025), new Tiny(2)));
        assertThrows(CacheException.class, () -> cache.get(repeat('k', 1025), Tiny.class));
        assertThrows(CacheException.class, () -> cache.get("\uD800", Tiny.class));
        assertThrows(CacheException.class, () -> new CacheConfig(0, 100));
        cache.close();
    }

    @Test
    void persistsMaximumLengthInternationalUtf8Key() throws Exception {
        File directory = new File(temporaryRoot, "unicode-key");
        Cache cache = Clorine.create(directory, new CacheConfig(1, 4096));
        String key = repeat('界', 339) + "🌱éab"; // 1,017 + 4 + 2 + 2 = 1,025 bytes.
        assertThrows(CacheException.class, () -> cache.put(key, new Tiny(11)));

        String maximum = repeat('界', 339) + "🌱éa"; // Exactly 1,024 UTF-8 bytes.
        cache.put(maximum, new Tiny(12));
        cache.flushAsync().get();
        assertEquals(12, cache.get(maximum, Tiny.class).v);
        cache.close();
    }

    @Test
    void putRejectsMalformedAndOversizedUnicodeKeys() {
        Cache cache = Clorine.createMemoryOnly();
        assertThrows(CacheException.class, () -> cache.put("bad\uD800key", new Tiny(1)));
        assertThrows(CacheException.class, () -> cache.put("bad\uDC00key", new Tiny(2)));
        assertThrows(CacheException.class,
                () -> cache.put(repeat('界', 400), new Tiny(3)));
        cache.close();
    }

    @Test
    void l1LookupFastPathStillRejectsInvalidUnicodeAndOversizedUtf8Keys() throws Exception {
        Cache cache = Clorine.createMemoryOnly();
        Tiny cached = new Tiny(7);
        cache.put("valid", cached);

        assertSame(cached, cache.get("valid", Tiny.class));
        assertSame(cached, cache.getAsync("valid", Tiny.class).get());

        String oversizedUtf8 = repeat('\u4E00', 400); // 400 chars, 1,200 UTF-8 bytes.
        assertEquals(400, oversizedUtf8.length());
        assertThrows(CacheException.class, () -> cache.get(oversizedUtf8, Tiny.class));
        assertThrows(CacheException.class, () -> cache.getAsync(oversizedUtf8, Tiny.class));

        String malformedUnicode = "bad\uD800key";
        assertThrows(CacheException.class, () -> cache.get(malformedUnicode, Tiny.class));
        assertThrows(CacheException.class, () -> cache.getAsync(malformedUnicode, Tiny.class));
        cache.close();
    }

    @Test
    void keyValidationAndUnsupportedModelValuesFailSynchronously() {
        Cache cache = Clorine.create(new File(temporaryRoot, "validation"));
        assertThrows(CacheException.class, () -> cache.put("", new User("x", 1)));
        assertThrows(CacheException.class, () -> cache.get("x", null));
        assertThrows(CacheException.class, () -> cache.put("x", new UnsupportedModel()));
        cache.close();
    }

    @Test
    void memoryCacheEvictsLeastRecentlyAccessedEntry() throws Exception {
        File directory = new File(temporaryRoot, "memory-lru");
        Cache cache = Clorine.create(directory, new CacheConfig(1, 4096));
        cache.put("a", new TextValue(repeat('a', 400)));
        cache.put("b", new TextValue(repeat('b', 400)));
        cache.flushAsync().get();

        File aFile = cacheFile(directory, "a");
        File bFile = cacheFile(directory, "b");
        assertTrue(aFile.setLastModified(1L));
        assertTrue(bFile.setLastModified(1L));
        assertEquals(repeat('a', 400), cache.get("a", TextValue.class).value); // Makes a the MRU entry.
        cache.put("c", new TextValue(repeat('c', 400))); // Forces b out of the 1 KiB L1 tier.
        cache.flushAsync().get();
        assertEquals(1, aFile.lastModified()); // L1 hit did not touch the disk file.
        assertEquals(repeat('b', 400), cache.get("b", TextValue.class).value); // b must be loaded from L2.
        assertTrue(bFile.lastModified() > aFile.lastModified());
        cache.close();
    }

    @Test
    void replacingMemoryEntryReusesItsWeightAndPreservesLruOrder() throws Exception {
        File directory = new File(temporaryRoot, "memory-replacement-lru");
        Cache cache = Clorine.create(directory, new CacheConfig(1, 4096));
        cache.put("a", new TextValue(repeat('x', 350)));
        cache.put("b", new TextValue(repeat('y', 350)));
        cache.flushAsync().get();

        TextValue updated = new TextValue(repeat('z', 700));
        cache.put("a", updated);
        cache.flushAsync().get();

        File aFile = cacheFile(directory, "a");
        File bFile = cacheFile(directory, "b");
        assertTrue(aFile.setLastModified(1L));
        assertTrue(bFile.setLastModified(1L));

        // The larger replacement must subtract the old entry's weight, evict b,
        // and retain a in L1 without touching its disk timestamp on the read.
        assertSame(updated, cache.get("a", TextValue.class));
        assertEquals(1L, aFile.lastModified());
        assertEquals(repeat('y', 350), cache.get("b", TextValue.class).value);
        assertTrue(bFile.lastModified() > 1L);
        cache.close();
    }

    @Test
    void l2ReadsThrottleFileTimestampRefreshesPerLiveKeyState() throws Exception {
        File directory = new File(temporaryRoot, "l2-refresh-throttle");
        Cache cache = Clorine.create(directory, new CacheConfig(1, 4096));
        cache.put("hot", new LargeTiny(1));
        cache.flushAsync().get();

        File file = cacheFile(directory, "hot");
        assertTrue(file.setLastModified(1L));
        assertEquals(1, cache.get("hot", LargeTiny.class).v);
        assertTrue(file.lastModified() > 1L);

        // A second L2 read inside the refresh interval must not inspect/change the mtime.
        assertTrue(file.setLastModified(1L));
        assertEquals(1, cache.get("hot", LargeTiny.class).v);
        assertEquals(1L, file.lastModified());
        cache.close();
    }

    @Test
    void diskCacheEvictsLeastRecentlyModifiedClorFile() throws Exception {
        File directory = new File(temporaryRoot, "disk-lru");
        Cache cache = Clorine.create(directory, new CacheConfig(1, 2));
        cache.put("a", new SizedTiny(1, 700));
        cache.put("b", new SizedTiny(2, 700));
        cache.flushAsync().get();
        File aFile = cacheFile(directory, "a");
        File bFile = cacheFile(directory, "b");
        assertTrue(aFile.setLastModified(1L));
        assertTrue(bFile.setLastModified(2L));

        cache.put("c", new SizedTiny(3, 700));
        cache.flushAsync().get();
        assertFalse(aFile.exists());
        assertTrue(bFile.exists());
        assertEquals(2, cache.get("b", SizedTiny.class).v);
        assertEquals(3, cache.get("c", SizedTiny.class).v);
        cache.close();
    }

    @Test
    void releasesKeyStateAfterDiskAndMemoryEviction() throws Exception {
        File diskDirectory = new File(temporaryRoot, "disk-state-release");
        Cache diskCache = Clorine.create(diskDirectory, new CacheConfig(1, 3));
        diskCache.put("a", new LargeTiny(1));
        diskCache.flushAsync().get();
        File aFile = cacheFile(diskDirectory, "a");
        assertTrue(aFile.setLastModified(1L));
        diskCache.put("b", new LargeTiny(2));
        diskCache.flushAsync().get();
        File bFile = cacheFile(diskDirectory, "b");
        assertTrue(bFile.setLastModified(2L));
        diskCache.put("c", new LargeTiny(3));
        diskCache.flushAsync().get();
        assertFalse(aFile.exists());

        // Once the L2 entry is evicted, its former model type must not remain associated.
        diskCache.put("a", new OtherTiny(3));
        diskCache.flushAsync().get();
        assertEquals(3, diskCache.get("a", OtherTiny.class).v);
        diskCache.close();

        File memoryDirectory = new File(temporaryRoot, "memory-state-release");
        Cache memoryCache = Clorine.create(memoryDirectory, new CacheConfig(1, 1));
        memoryCache.put("memory-only", new SizedTiny(1, 700));
        memoryCache.put("displacing", new SizedTiny(2, 700));
        memoryCache.flushAsync().get();

        // The earlier entry is displaced from the bounded tiers before its key is reused.
        memoryCache.put("memory-only", new OtherTiny(4));
        assertEquals(4, memoryCache.get("memory-only", OtherTiny.class).v);
        memoryCache.close();
    }

    @Test
    void reopeningDoesNotLoadAllEntriesEagerlyAndIgnoresOtherExtensions() throws Exception {
        File directory = new File(temporaryRoot, "lazy");
        Cache cache = Clorine.create(directory);
        cache.put("known", new User("disk", 4));
        cache.flushAsync().get();
        cache.close();
        Files.write(new File(directory, "entries/ignored.bin").toPath(), new byte[]{1, 2, 3});
        Cache reopened = Clorine.create(directory);
        assertEquals("disk", reopened.get("known", User.class).name);
        reopened.close();
    }

    private static File[] clorFiles(File directory) {
        File entries = new File(directory, "entries");
        File[] files = entries.listFiles((dir, name) -> name.endsWith(".clor"));
        return files == null ? new File[0] : files;
    }

    private static String repeat(char value, int count) {
        StringBuilder builder = new StringBuilder(count);
        for (int i = 0; i < count; i++) {
            builder.append(value);
        }
        return builder.toString();
    }

    private static File cacheFile(File directory, String key) throws Exception {
        byte[] digest = java.security.MessageDigest.getInstance("SHA-256")
                .digest(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        StringBuilder hex = new StringBuilder();
        for (byte item : digest) {
            hex.append(String.format("%02x", item & 0xff));
        }
        return new File(new File(directory, "entries"), hex.toString() + ".clor");
    }

    public static final class TextValue {
        String value;

        public TextValue() {
        }

        TextValue(String value) {
            this.value = value;
        }




    }

    public static final class LargeTiny {
        int v;
        String padding = "x".repeat(1200);

        public LargeTiny() {
        }

        LargeTiny(int value) {
            this.v = value;
        }
    }

    public static final class SizedTiny {
        int v;
        String padding;

        public SizedTiny() {
        }

        SizedTiny(int value, int payloadBytes) {
            this.v = value;
            this.padding = repeat('x', payloadBytes);
        }
    }

    public static final class Tiny {
        int v;

        public Tiny() {
        }

        Tiny(int value) {
            this.v = value;
        }




    }

    public static final class OtherTiny {
        int v;

        public OtherTiny() {
        }

        OtherTiny(int value) {
            this.v = value;
        }




    }

    public static final class User {
        String name;
        int age;

        public User() {
        }

        User(String name, int age) {
            this.name = name;
            this.age = age;
        }




    }

    public static final class UnsupportedModel {
        double unsupported = 1.0d;

        public UnsupportedModel() {
        }
    }
}

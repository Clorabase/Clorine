package com.clorabase.clorine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.clorabase.clorine.codecs.ModelFactory;
import com.clorabase.clorine.codecs.PayloadCodec;
import com.clorabase.clorine.codecs.StandaloneCodec;
import com.clorabase.clorine.codecs.Utf8Codec;
import com.clorabase.clorine.internals.EntryFileIO;
import com.clorabase.clorine.internals.FileStore;
import com.clorabase.clorine.internals.MemoryTier;
import com.clorabase.clorine.internals.StandaloneFile;

import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static org.junit.jupiter.api.Assertions.*;

class ClorineCacheTest {
    // Keep test mtimes aligned to two-second boundaries so coarse filesystems
    // preserve both the values and their intended ordering.
    private static final long EARLIER_TEST_MTIME_MILLIS = 10_000L;
    private static final long LATER_TEST_MTIME_MILLIS = 20_000L;

    @TempDir
    File temporaryRoot;

    @Test
    void typedCacheEnforcesHomogeneousModelAndUsesTypedLookups() throws Exception {
        Cache cache = Clorine.createMemoryOnly();
        try {
            TypedCache<Tiny> typed = cache.typed(Tiny.class);
            Tiny original = new Tiny(41);
            typed.put("typed-key", original);

            assertSame(original, typed.get("typed-key"));
            assertEquals(41, typed.getAsync("typed-key").get().v);
            assertSame(original, cache.get("typed-key", Tiny.class));

            assertThrows(CacheException.class,
                    () -> cache.put("wrong-model", new OtherTiny(7)));
            assertThrows(CacheException.class,
                    () -> cache.get("typed-key", OtherTiny.class));
            assertThrows(CacheException.class,
                    () -> cache.typed(OtherTiny.class));
        } finally {
            cache.close();
        }
    }

    @Test
    void typedCacheCanAdoptMatchingResidentValuesButRejectsMismatchedOnes() {
        Cache matching = Clorine.createMemoryOnly();
        try {
            Tiny value = new Tiny(17);
            matching.put("existing", value);
            TypedCache<Tiny> typed = matching.typed(Tiny.class);
            assertSame(value, typed.get("existing"));
        } finally {
            matching.close();
        }

        Cache mismatched = Clorine.createMemoryOnly();
        try {
            mismatched.put("existing", new OtherTiny(19));
            assertThrows(CacheException.class, () -> mismatched.typed(Tiny.class));
        } finally {
            mismatched.close();
        }
    }

    @Test
    void typedCacheDecodesPersistedModelsUsingItsDeclaredType() throws Exception {
        File directory = new File(temporaryRoot, "typed-cache-persistence");
        Cache first = Clorine.create(directory);
        try {
            TypedCache<User> typed = first.typed(User.class);
            typed.put("persisted", new User("typed-user", 29));
            typed.flushAsync().get(10, TimeUnit.SECONDS);
        } finally {
            first.close();
        }

        Cache reopened = Clorine.create(directory);
        try {
            TypedCache<User> typed = reopened.typed(User.class);
            User restored = typed.get("persisted");
            assertNotNull(restored);
            assertEquals("typed-user", restored.name);
            assertEquals(29, restored.age);
        } finally {
            reopened.close();
        }
    }

    @Test
    void largeEntryFilesWriteAndValidatePayloadWithoutBufferedCopy() throws Exception {
        File entries = new File(temporaryRoot, "large-entry-files");
        File temporary = new File(temporaryRoot, "large-entry-temporary");
        assertTrue(entries.mkdirs());
        assertTrue(temporary.mkdirs());

        EntryFileIO entryFileIO = new EntryFileIO(entries, temporary);
        int[] payloadSizes = { 64 * 1024, 256 * 1024, 1024 * 1024 };
        for (int payloadSize : payloadSizes) {
            String key = "large-entry-" + payloadSize;
            byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
            byte[] payload = new byte[payloadSize];
            int value = 0x13579BDF;
            for (int i = 0; i < payload.length; i++) {
                value ^= value << 13;
                value ^= value >>> 17;
                value ^= value << 5;
                payload[i] = (byte) value;
            }

            File target = entryFileIO.fileForKey(keyBytes);
            assertEquals(EntryFileIO.completeFileSize(keyBytes, payload.length),
                    entryFileIO.write(target, keyBytes, payload));
            assertEquals(EntryFileIO.completeFileSize(keyBytes, payload.length), target.length());

            EntryFileIO.PayloadBuffer read = entryFileIO.readPayloadBuffer(target, key);
            assertEquals(payload.length, read.length);
            assertArrayEquals(payload, Arrays.copyOfRange(read.data, read.offset, read.offset + read.length));
        }
    }

    @Test
    void fileStoreEvictionListenersReceiveEmbeddedKeysByDefault() throws Exception {
        File directory = new File(temporaryRoot, "file-store-listener");
        FileStore fileStore = new FileStore(directory);
        byte[] payload = new byte[32];
        long diskCapacity = FileStore.completeFileSize("first", payload.length);
        AtomicReference<String> evictedKey = new AtomicReference<String>();
        FileStore.EvictionListener listener = (file, embeddedKey) -> evictedKey.set(embeddedKey);

        fileStore.write("first", payload, diskCapacity, listener);
        fileStore.write("other", payload, diskCapacity, listener);

        assertEquals("first", evictedKey.get());
        assertFalse(fileStore.entryExists("first"));
        assertTrue(fileStore.entryExists("other"));
    }

    @Test
    void memoryTierEvictionCallbacksAvoidResultListAndPreserveListCompatibility() {
        MemoryTier callbackTier = new MemoryTier(10L);
        List<String> callbackEvictions = new ArrayList<String>();
        callbackTier.putValue("first", new Object(), 8L, callbackEvictions::add);
        callbackTier.putValue("second", new Object(), 8L, callbackEvictions::add);
        assertEquals(List.of("first"), callbackEvictions);
        assertNull(callbackTier.get("first"));
        assertNotNull(callbackTier.get("second"));

        List<String> resizedEvictions = new ArrayList<String>();
        callbackTier.setMaxBytes(0L, resizedEvictions::add);
        assertEquals(List.of("second"), resizedEvictions);
        assertNull(callbackTier.get("second"));

        MemoryTier listTier = new MemoryTier(10L);
        listTier.putValue("first", new Object(), 8L);
        List<String> returnedEvictions = listTier.putValue("second", new Object(), 8L);
        assertEquals(List.of("first"), returnedEvictions);
        assertNotNull(listTier.get("second"));

        MemoryTier legacyResizeTier = new MemoryTier(16L);
        legacyResizeTier.putValue("first", new Object(), 8L);
        legacyResizeTier.putValue("second", new Object(), 8L);
        assertEquals(List.of("first"), legacyResizeTier.setMaxBytes(8L));
        assertNotNull(legacyResizeTier.get("second"));
    }

    @Test
    void memoryTierUsesInsertionOrderBelowThresholdAndClockSecondChanceAboveIt() {
        MemoryTier fifoTier = new MemoryTier(100L);
        fifoTier.putValue("first", new Object(), 20L);
        fifoTier.putValue("second", new Object(), 29L);
        assertNotNull(fifoTier.get("first"));

        // At 49% occupancy the hit does not set a reference bit. The next insertion reaches
        // capacity, activates tracking only after this hit, and evicts the oldest entry.
        fifoTier.putValue("overflow", new Object(), 52L);
        assertNull(fifoTier.peek("first"));
        assertNotNull(fifoTier.peek("second"));
        assertNotNull(fifoTier.peek("overflow"));

        MemoryTier clockTier = new MemoryTier(100L);
        clockTier.putValue("first", new Object(), 20L);
        clockTier.putValue("second", new Object(), 30L);
        assertNotNull(clockTier.get("first"));

        // Exactly 50% activates CLOCK. The first entry receives a second chance, so the
        // untouched second entry is evicted instead.
        clockTier.putValue("overflow", new Object(), 52L);
        assertNotNull(clockTier.peek("first"));
        assertNull(clockTier.peek("second"));
        assertNotNull(clockTier.peek("overflow"));
    }

    @Test
    void memoryTierDefersClockLinksUntilActivationAndBuildsFromLiveFifoOrder() throws Exception {
        MemoryTier tier = new MemoryTier(100L);
        tier.putValue("first", new Object(), 20L);
        tier.putValue("second", new Object(), 20L);
        MemoryTier.Entry first = tier.peek("first");
        assertNotNull(first);

        Object writerState = memoryTierWriterState(tier);
        assertNull(readField(writerState, "clockHand"));
        assertNull(readField(first, "previous"));
        assertNull(readField(first, "next"));

        // Replacement and removal before activation do not maintain intrusive CLOCK links.
        tier.putValue("first", new Object(), 10L);
        tier.removeEntry("second");
        tier.putValue("third", new Object(), 40L); // 50%: materialize CLOCK from live FIFO order.

        MemoryTier.Entry replacementFirst = tier.peek("first");
        MemoryTier.Entry third = tier.peek("third");
        assertNotNull(replacementFirst);
        assertNotNull(third);
        assertSame(replacementFirst, readField(writerState, "clockHand"));
        assertSame(third, readField(replacementFirst, "next"));
        assertSame(replacementFirst, readField(third, "next"));

        // The replacement is the oldest live entry. Its successful read earns a second chance,
        // so the next live entry is selected first when capacity is exceeded.
        assertSame(replacementFirst.value, tier.get("first").value);
        tier.putValue("overflow", new Object(), 60L);
        assertNotNull(tier.peek("first"));
        assertNull(tier.peek("third"));
        assertNotNull(tier.peek("overflow"));
    }

    @Test
    void memoryTierRadixSnapshotPreservesInsertionOrderAcrossRemovalAndReplacement() throws Exception {
        int entryCount = 4_096;
        MemoryTier tier = new MemoryTier(entryCount * 4L);
        List<String> expectedOrder = new ArrayList<String>(entryCount);

        for (int i = 0; i < entryCount; i++) {
            String key = "radix-key-" + i;
            tier.putValue(key, new Object(), 1L);
            expectedOrder.add(key);
        }

        for (int i = 0; i < entryCount; i += 5) {
            String key = "radix-key-" + i;
            tier.removeEntry(key);
            expectedOrder.remove(key);
        }

        for (int i = 1; i < entryCount; i += 7) {
            String key = "radix-key-" + i;
            if (expectedOrder.remove(key)) {
                tier.putValue(key, new Object(), 1L);
                expectedOrder.add(key);
            }
        }

        // Shrinking to twice the current weight activates CLOCK without evicting an entry.
        tier.setMaxBytes(expectedOrder.size() * 2L);
        Object writerState = memoryTierWriterState(tier);
        MemoryTier.Entry hand = (MemoryTier.Entry) readField(writerState, "clockHand");
        MemoryTier.Entry current = hand;

        for (String key : expectedOrder) {
            assertSame(tier.peek(key), current, "Unexpected CLOCK order at key " + key);
            current = (MemoryTier.Entry) readField(current, "next");
        }
        assertSame(hand, current, "CLOCK ring must close after the final live entry");
    }

    @Test
    void memoryTierBelowThresholdReplacementDoesNotMaintainClockLinks() throws Exception {
        MemoryTier tier = new MemoryTier(1_000L);
        for (int i = 0; i < 1_000; i++) {
            tier.putValue("same-key", new Object(), 1L);
        }

        Object writerState = memoryTierWriterState(tier);
        MemoryTier.Entry current = tier.peek("same-key");
        assertNotNull(current);
        assertNull(readField(writerState, "clockHand"));
        assertNull(readField(current, "previous"));
        assertNull(readField(current, "next"));
        assertEquals(1_000, ((Integer) readField(writerState, "nextInsertionOrder")).intValue());
    }

    @Test
    void memoryTierRebasesInsertionSequenceBeforeIntegerOverflow() throws Exception {
        MemoryTier tier = new MemoryTier(100L);
        tier.putValue("first", new Object(), 20L);
        tier.putValue("second", new Object(), 20L);

        Object writerState = memoryTierWriterState(tier);
        Field sequenceField = writerState.getClass().getDeclaredField("nextInsertionOrder");
        sequenceField.setAccessible(true);
        sequenceField.setInt(writerState, Integer.MAX_VALUE);

        tier.putValue("third", new Object(), 10L); // Triggers activation after sequence rebasing.

        assertSame(tier.peek("first"), readField(writerState, "clockHand"));
        MemoryTier.Entry second = tier.peek("second");
        MemoryTier.Entry third = tier.peek("third");
        assertSame(second, readField(tier.peek("first"), "next"));
        assertSame(third, readField(second, "next"));
        assertSame(tier.peek("first"), readField(third, "next"));
    }

    @Test
    void memoryTierZeroCapacityShrinkUsesFifoBeforeClockActivation() {
        MemoryTier tier = new MemoryTier(100L);
        tier.putValue("first", new Object(), 20L);
        tier.putValue("second", new Object(), 20L);
        List<String> evicted = new ArrayList<String>();

        tier.setMaxBytes(0L, evicted::add);

        assertEquals(List.of("first", "second"), evicted);
        assertNull(tier.peek("first"));
        assertNull(tier.peek("second"));
    }

    @Test
    void memoryTierCapacityShrinkActivatesTrackingAndGrowthDoesNotDisableIt() {
        MemoryTier tier = new MemoryTier(100L);
        tier.putValue("first", new Object(), 25L);
        tier.putValue("second", new Object(), 24L);
        assertNotNull(tier.get("first")); // Below threshold: no reference bit is set.

        // Shrinking to 98 bytes makes the 49-byte occupancy meet the new threshold.
        tier.setMaxBytes(98L);
        assertNotNull(tier.get("first"));
        tier.setMaxBytes(200L);

        // Tracking remains enabled after growth. The referenced first entry gets a second
        // chance and the second entry becomes the eviction candidate.
        tier.putValue("overflow", new Object(), 152L);
        assertNotNull(tier.peek("first"));
        assertNull(tier.peek("second"));
        assertNotNull(tier.peek("overflow"));
    }

    @Test
    void memoryTierClearStartsANewUntrackedOccupancyCycle() {
        MemoryTier tier = new MemoryTier(100L);
        tier.putValue("old", new Object(), 50L);
        assertNotNull(tier.get("old"));
        tier.clear();

        tier.putValue("first", new Object(), 20L);
        tier.putValue("second", new Object(), 29L);
        assertNotNull(tier.get("first"));
        tier.putValue("overflow", new Object(), 52L);

        // The post-clear read occurred below the new threshold, so it must not protect first.
        assertNull(tier.peek("first"));
        assertNotNull(tier.peek("second"));
        assertNotNull(tier.peek("overflow"));
    }

    @Test
    void memoryTierClockNeverEvictsTheEntryBeingInserted() {
        MemoryTier tier = new MemoryTier(100L);
        tier.putValue("first", new Object(), 40L);
        tier.putValue("second", new Object(), 40L);
        tier.get("first");
        tier.get("second");

        // Both existing entries need a second chance. The insertion itself needs multiple
        // victims, but the newly published entry must be excluded from its own eviction pass.
        tier.putValue("new", new Object(), 90L);
        assertNotNull(tier.peek("new"));
        assertNull(tier.peek("first"));
        assertNull(tier.peek("second"));
    }

    @Test
    void invalidTypedLookupDoesNotProtectAnL1EntryFromClockEviction() {
        try (Cache cache = Clorine.createMemoryOnly(new CacheConfig(1, 1))) {
            cache.put("first", new SizedTiny(1, 400));
            cache.put("second", new SizedTiny(2, 400));

            assertThrows(CacheException.class, () -> cache.get("first", OtherTiny.class));

            // The failed type lookup must not set the CLOCK reference bit. The first inserted
            // entry therefore remains the eviction candidate when the third model is admitted.
            cache.put("new", new SizedTiny(3, 400));
            assertNull(cache.get("first", SizedTiny.class));
            assertNotNull(cache.get("second", SizedTiny.class));
            assertNotNull(cache.get("new", SizedTiny.class));
        }
    }

    @Test
    void successfulTypedLookupMarksAnL1EntryForClockSecondChance() {
        try (Cache cache = Clorine.createMemoryOnly(new CacheConfig(1, 1))) {
            cache.put("first", new SizedTiny(1, 400));
            cache.put("second", new SizedTiny(2, 400));

            assertEquals(1, cache.get("first", SizedTiny.class).v);
            cache.put("new", new SizedTiny(3, 400));

            assertNotNull(cache.get("first", SizedTiny.class));
            assertNull(cache.get("second", SizedTiny.class));
            assertNotNull(cache.get("new", SizedTiny.class));
        }
    }

    @Test
    void memoryTierClockListRemainsSafeWithConcurrentReadersAndWriters() throws Exception {
        MemoryTier tier = new MemoryTier(2_100L);
        for (int i = 0; i < 64; i++) {
            tier.putValue("key-" + i, new Object(), 32L);
        }

        java.util.concurrent.ExecutorService pool =
                java.util.concurrent.Executors.newFixedThreadPool(8);
        java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
        List<Future<?>> tasks = new ArrayList<Future<?>>();
        try {
            for (int thread = 0; thread < 7; thread++) {
                final int seed = thread;
                tasks.add(pool.submit(() -> {
                    start.await();
                    for (int i = 0; i < 10_000; i++) {
                        tier.get("key-0");
                        tier.get("key-" + ((i * 17 + seed) & 63));
                    }
                    return null;
                }));
            }
            tasks.add(pool.submit(() -> {
                start.await();
                for (int i = 0; i < 1_000; i++) {
                    // A single writer models ClorineCache.lock serializing mutations while
                    // multiple readers update only the per-entry reference bit.
                    tier.putValue("writer-" + (i & 7), new Object(), 16L);
                }
                return null;
            }));
            start.countDown();
            for (Future<?> task : tasks) {
                task.get();
            }
        } finally {
            pool.shutdown();
            assertTrue(pool.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
        }

        tier.setMaxBytes(2_100L);
        for (int i = 0; i < 64; i++) {
            MemoryTier.Entry entry = tier.peek("key-" + i);
            if (entry != null) {
                assertTrue(entry.isValid());
            }
        }
    }

    @Test
    void memoryTierSameWeightReplacementsPreserveCapacityAccounting() {
        MemoryTier tier = new MemoryTier(10L);
        tier.putValue("first", new Object(), 6L);
        for (int i = 0; i < 100; i++) {
            tier.putValue("first", new Object(), 6L);
        }
        tier.putValue("second", new Object(), 4L);

        assertNotNull(tier.get("first"));
        assertNotNull(tier.get("second"));

        assertEquals(List.of("first"), tier.setMaxBytes(4L));
        assertNull(tier.get("first"));
        assertNotNull(tier.get("second"));
    }

    @Test
    void memoryOnlyRemoveRemainsCorrectWhenStandaloneInsertionRacesRemoval() throws Exception {
        try (Cache cache = Clorine.createMemoryOnly(new CacheConfig(1024, 1024))) {
            java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(2);
            try {
                for (int i = 0; i < 500; i++) {
                    final int iteration = i;
                    cache.remove("shared-key");
                    java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
                    Future<?> put = pool.submit(() -> {
                        start.await();
                        cache.put("shared-key", "standalone-" + iteration);
                        return null;
                    });
                    Future<?> remove = pool.submit(() -> {
                        start.await();
                        cache.remove("shared-key");
                        return null;
                    });
                    start.countDown();
                    put.get();
                    remove.get();
                    cache.remove("shared-key");
                    assertNull(cache.get("shared-key", String.class));
                }
            } finally {
                pool.shutdown();
                assertTrue(pool.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void monitorGuardedOperationsDoNotAcquireLifecycleReadLock() throws Exception {
        File directory = new File(temporaryRoot, "lifecycle-lock-bypass");
        ClorineCache cache = new ClorineCache(directory, new CacheConfig(1024L, 4096L, 16));
        try {
            java.lang.reflect.Field lifecycleField = ClorineCache.class.getDeclaredField("lifecycleLock");
            lifecycleField.setAccessible(true);
            ReentrantReadWriteLock lifecycleLock = (ReentrantReadWriteLock) lifecycleField.get(cache);
            FutureTask<Void> operationTask = new FutureTask<Void>(() -> {
                cache.put("lifecycle-pojo", new User("Ada", 37));
                cache.put("lifecycle-standalone", "value");
                cache.remove("lifecycle-standalone");
                Future<User> asyncMiss = cache.getAsync("lifecycle-async-miss", User.class);
                assertNull(asyncMiss.get(5L, TimeUnit.SECONDS));
                cache.remove("lifecycle-pojo");
                return null;
            });

            lifecycleLock.writeLock().lock();
            Thread worker = new Thread(operationTask, "clorine-lifecycle-lock-bypass-test");
            worker.start();
            try {
                operationTask.get(5L, TimeUnit.SECONDS);
            } finally {
                lifecycleLock.writeLock().unlock();
            }
            cache.flushAsync().get(10L, TimeUnit.SECONDS);
        } finally {
            cache.close();
        }
    }

    @Test
    void memoryOnlyStandaloneOperationsDoNotAcquireKeyMutationStripes() throws Exception {
        ClorineCache cache = new ClorineCache(new CacheConfig(1024L, 1024L, 16));
        try {
            assertCompletesWhileKeyStripeIsHeld(cache, "memory-only-standalone",
                    () -> cache.put("memory-only-standalone", "value"));
            assertCompletesWhileKeyStripeIsHeld(cache, "memory-only-standalone",
                    () -> cache.remove("memory-only-standalone"));
            assertCompletesWhileKeyStripeIsHeld(cache, "memory-only-miss",
                    () -> assertNull(cache.get("memory-only-miss", String.class)));
            assertCompletesWhileKeyStripeIsHeld(cache, "memory-only-remove-miss",
                    () -> cache.remove("memory-only-remove-miss"));
        } finally {
            cache.close();
        }
    }

    private static void assertCompletesWhileKeyStripeIsHeld(
            ClorineCache cache, String key, Runnable operation) throws Exception {
        java.lang.reflect.Method lookup = ClorineCache.class.getDeclaredMethod("keyMutationLock", String.class);
        lookup.setAccessible(true);
        ReentrantLock stripe = (ReentrantLock) lookup.invoke(cache, key);
        FutureTask<Void> operationTask = new FutureTask<Void>(() -> {
            operation.run();
            return null;
        });
        stripe.lock();
        Thread worker = new Thread(operationTask, "clorine-memory-only-lock-bypass-test");
        worker.start();
        try {
            operationTask.get(5L, TimeUnit.SECONDS);
        } finally {
            stripe.unlock();
        }
    }

    @Test
    void memoryOnlyStandaloneSizeAccountingSupportsInsertReplaceAndRemove() {
        try (Cache cache = Clorine.createMemoryOnly(new CacheConfig(4, 1))) {
            cache.put("first", "before");
            cache.put("second", Map.of("nested", new int[]{1, 2, 3}));
            assertEquals("before", cache.get("first", String.class));
            Map<?, ?> nested = cache.get("second", Map.class);
            assertArrayEquals(new int[]{1, 2, 3}, (int[]) nested.get("nested"));

            cache.put("first", repeat('x', 180));
            assertEquals(repeat('x', 180), cache.get("first", String.class));
            cache.remove("second");
            assertNull(cache.get("second", Object.class));
        }
    }

    @Test
    void memoryOnlyStandaloneMutationsReuseConcurrentNamespaceMap() throws Exception {
        try (Cache cache = Clorine.createMemoryOnly()) {
            Object namespace = readField(readField(cache, "standalone"), "values");
            assertTrue(namespace instanceof java.util.concurrent.ConcurrentHashMap);
            cache.put("first", "one");
            cache.put("second", "two");
            cache.put("first", "updated");
            cache.remove("second");
            assertSame(namespace, readField(readField(cache, "standalone"), "values"),
                    "memory-only standalone mutations must not copy the complete namespace");
            assertEquals("updated", cache.get("first", String.class));
            assertNull(cache.get("second", Object.class));
        }
    }

    @Test
    void standaloneCopyAndMeasurementMatchTheEncodedValueInOneTraversal() {
        Map<String, Object> nested = new java.util.LinkedHashMap<String, Object>();
        nested.put("zeta-🌱", new String[]{"ASCII", "éclair", null, "雪"});
        Map<String, Object> child = new java.util.LinkedHashMap<String, Object>();
        child.put("numbers", new long[]{1L, -2L, Long.MAX_VALUE});
        child.put("flags", new boolean[]{true, false, true});
        child.put("nullable", null);
        child.put("text", "AéЖ雪🌱");
        nested.put("alpha", child);
        nested.put("bytes", new byte[]{0, 1, -1});
        nested.put("floats", new float[]{Float.intBitsToFloat(0x7FC01234), -0.0f});

        StandaloneCodec.CopiedValue result = StandaloneCodec.copyAndMeasureValue(nested);
        assertEquals(StandaloneCodec.measureStandaloneValueSize(nested), result.encodedSize());
        assertEquals(StandaloneCodec.encodeValueBytes(nested).length, result.encodedSize());
        assertNotSame(nested, result.value());

        @SuppressWarnings("unchecked")
        Map<String, Object> copied = (Map<String, Object>) result.value();
        assertEquals(java.util.Arrays.asList("alpha", "bytes", "floats", "zeta-🌱"),
                new java.util.ArrayList<String>(copied.keySet()));
        assertNotSame(nested.get("bytes"), copied.get("bytes"));
        assertNotSame(nested.get("floats"), copied.get("floats"));

        int keyLength = Utf8Codec.validateCacheKeyAndGetLength("key-雪-🌱");
        assertEquals("key-雪-🌱".getBytes(java.nio.charset.StandardCharsets.UTF_8).length, keyLength);
        assertThrows(CacheException.class, () -> StandaloneCodec.copyAndMeasureValue(null));
        assertThrows(CacheException.class, () -> Utf8Codec.validateCacheKeyAndGetLength("bad\uD800"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void standaloneReadsReturnImmutableScalarsAndDefensivelyCopyMutableValues() throws Exception {
        try (Cache cache = Clorine.createMemoryOnly()) {
            Double scalar = Double.valueOf(123.5d);
            cache.put("scalar", scalar);
            assertSame(scalar, cache.get("scalar", Double.class));

            Object[] immutableScalars = new Object[]{
                    "text", Boolean.TRUE, Integer.valueOf(7), Long.valueOf(8L),
                    Float.valueOf(9.5f), Double.valueOf(10.5d), Short.valueOf((short) 11),
                    Byte.valueOf((byte) 12), Character.valueOf('c')
            };
            for (int i = 0; i < immutableScalars.length; i++) {
                String scalarKey = "immutable-scalar-" + i;
                cache.put(scalarKey, immutableScalars[i]);
                assertSame(immutableScalars[i], cache.get(scalarKey, Object.class));
            }

            cache.put("primitive", Integer.valueOf(42));
            assertEquals(Integer.valueOf(42), cache.get("primitive", int.class));
            assertThrows(CacheException.class,
                    () -> StandaloneCodec.copyStoredValue(new java.math.BigDecimal("123.5")));
            assertThrows(CacheException.class, () -> cache.get("scalar", String.class));

            byte[] originalArray = new byte[]{1, 2, 3};
            cache.put("array", originalArray);
            byte[] firstArrayRead = cache.get("array", byte[].class);
            assertNotSame(originalArray, firstArrayRead);
            firstArrayRead[0] = 99;
            assertArrayEquals(new byte[]{1, 2, 3}, cache.get("array", byte[].class));

            boolean[] booleanArray = new boolean[]{true, false};
            long[] longArray = new long[]{8L, 13L};
            float[] floatArray = new float[]{1.5f, 2.5f};
            String[] stringArray = new String[]{"alpha", "beta"};
            cache.put("boolean-array", booleanArray);
            cache.put("long-array", longArray);
            cache.put("float-array", floatArray);
            cache.put("string-array", stringArray);
            assertNotSame(booleanArray, cache.get("boolean-array", boolean[].class));
            assertNotSame(longArray, cache.get("long-array", long[].class));
            assertNotSame(floatArray, cache.get("float-array", float[].class));
            assertNotSame(stringArray, cache.get("string-array", String[].class));
            assertArrayEquals(booleanArray, cache.get("boolean-array", boolean[].class));
            assertArrayEquals(longArray, cache.get("long-array", long[].class));
            assertArrayEquals(floatArray, cache.get("float-array", float[].class));
            assertArrayEquals(stringArray, cache.get("string-array", String[].class));

            Map<String, Object> nested = new java.util.LinkedHashMap<String, Object>();
            nested.put("numbers", new int[]{4, 5, 6});
            Map<String, Object> child = new java.util.LinkedHashMap<String, Object>();
            child.put("labels", new String[]{"one", "two"});
            child.put("nullable", null);
            nested.put("child", child);
            cache.put("map", nested);

            Map<String, Object> firstMapRead = (Map<String, Object>) cache.get("map", Map.class);
            ((int[]) firstMapRead.get("numbers"))[0] = 100;
            Map<String, Object> firstChildRead = (Map<String, Object>) firstMapRead.get("child");
            ((String[]) firstChildRead.get("labels"))[0] = "changed";
            firstChildRead.put("extra", "mutation");

            Map<String, Object> secondMapRead = (Map<String, Object>) cache.get("map", Map.class);
            assertArrayEquals(new int[]{4, 5, 6}, (int[]) secondMapRead.get("numbers"));
            Map<String, Object> secondChildRead = (Map<String, Object>) secondMapRead.get("child");
            assertArrayEquals(new String[]{"one", "two"}, (String[]) secondChildRead.get("labels"));
            assertNull(secondChildRead.get("nullable"));
            assertFalse(secondChildRead.containsKey("extra"));

            Map<String, Object> asyncMapRead = (Map<String, Object>) cache.getAsync("map", Map.class).get();
            ((int[]) asyncMapRead.get("numbers"))[1] = 200;
            assertArrayEquals(new int[]{4, 5, 6}, (int[]) cache.get("map", Map.class).get("numbers"));
        }

        Cache closedWithStandaloneValue = Clorine.createMemoryOnly();
        closedWithStandaloneValue.put("stored", "value");
        closedWithStandaloneValue.close();
        assertThrows(CacheException.class,
                () -> closedWithStandaloneValue.get("stored", String.class));
        assertThrows(CacheException.class,
                () -> closedWithStandaloneValue.getAsync("stored", String.class));
    }

    @Test
    @SuppressWarnings("try") // Explicit close is required to assert closed-cache behavior.
    void standaloneMissDetectsPojoFilesAfterReopen() throws Exception {
        File directory = new File(temporaryRoot, "standalone-miss-pojo-conflict");
        try (Cache original = Clorine.create(directory, new CacheConfig(1, 4096, 1024))) {
            original.put("disk-pojo", new LargeTiny(42));
            original.flushAsync().get();
        }

        try (Cache reopened = Clorine.create(directory, new CacheConfig(1, 4096, 1024))) {
            assertThrows(CacheException.class,
                    () -> reopened.get("disk-pojo", String.class));
            assertNull(reopened.get("missing-standalone", String.class));
            reopened.close(); // Preserve the explicit closed-cache precedence assertion below.
            assertThrows(CacheException.class,
                    () -> reopened.get("missing-after-close", String.class));
        }
    }

    @Test
    void standaloneMissDetectsPojoStateBeforeDiskWriteCompletes() {
        try (Cache cache = Clorine.create(
                new File(temporaryRoot, "standalone-miss-pending-pojo"),
                new CacheConfig(1, 4096, 1024))) {
            cache.put("pending-pojo", new LargeTiny(7));
            assertThrows(CacheException.class,
                    () -> cache.get("pending-pojo", String.class));
        }
    }

    @Test
    void standaloneCodecDefaultAndExactSizedEncodersAgree() {
        Map<String, Object> values = new java.util.LinkedHashMap<String, Object>();
        values.put("alpha", "one");
        values.put("nested", Map.of("z", 9, "a", new int[]{1, 2, 3}));
        values.put("omega", new byte[]{4, 5, 6});

        int expectedLength = StandaloneCodec.measureEncodedMapSize(values);
        byte[] defaultEncoded = StandaloneCodec.encodeMap(values);
        byte[] exactEncoded = StandaloneCodec.encodeMap(values, expectedLength);
        StandaloneCodec.EncodedSnapshot defaultIndexed = StandaloneCodec.encodeIndexedMap(values);
        StandaloneCodec.EncodedSnapshot exactIndexed = StandaloneCodec.encodeIndexedMap(values, expectedLength);

        assertEquals(expectedLength, defaultEncoded.length);
        assertArrayEquals(defaultEncoded, exactEncoded);
        assertArrayEquals(defaultEncoded, defaultIndexed.payload);
        assertArrayEquals(defaultEncoded, exactIndexed.payload);
        assertEquals(StandaloneCodec.decodeMap(defaultEncoded).keySet(), values.keySet());
    }

    @Test
    void standaloneStringDecoderHandlesDirectAsciiAndUtf8Slices() {
        Map<String, Object> values = new java.util.LinkedHashMap<String, Object>();
        values.put("ascii", "plain ASCII value");
        values.put("empty", "");
        values.put("unicode", "éЖ雪🌱𐐷");
        values.put("strings", new String[]{"", null, "ASCII", "café", "🌍"});

        Map<String, Object> nested = new java.util.LinkedHashMap<String, Object>();
        nested.put("nested-ascii", "nested value");
        nested.put("clé-雪", "value-🌱");
        values.put("nested", nested);

        byte[] encoded = StandaloneCodec.encodeMap(values);
        Map<String, Object> decoded = StandaloneCodec.decodeMap(encoded);
        StandaloneCodec.DecodedSnapshot indexed = StandaloneCodec.decodeIndexedMap(encoded);

        assertEquals("plain ASCII value", decoded.get("ascii"));
        assertEquals("", decoded.get("empty"));
        assertEquals("éЖ雪🌱𐐷", decoded.get("unicode"));
        assertArrayEquals(new String[]{"", null, "ASCII", "café", "🌍"},
                (String[]) decoded.get("strings"));
        assertEquals(nested, decoded.get("nested"));
        assertEquals(decoded.get("unicode"), indexed.values.get("unicode"));
        assertArrayEquals((String[]) decoded.get("strings"),
                (String[]) indexed.values.get("strings"));
    }

    @Test
    void standaloneStringDecoderRejectsMalformedUtf8AndTruncatedSlices() {
        byte[] malformedUtf8 = new byte[]{
                0, 0, 0, 1,             // map entry count
                0, 0, 0, 1, 'k',        // key
                1,                      // STRING type
                0, 0, 0, 2, (byte) 0xC0, (byte) 0x80
        };
        assertThrows(CacheException.class, () -> StandaloneCodec.decodeMap(malformedUtf8));
        assertThrows(CacheException.class,
                () -> StandaloneCodec.decodeIndexedMap(malformedUtf8));

        byte[] truncatedString = new byte[]{
                0, 0, 0, 1,
                0, 0, 0, 1, 'k',
                1,
                0, 0, 0, 4, 'a', 'b'
        };
        assertThrows(CacheException.class, () -> StandaloneCodec.decodeMap(truncatedString));
        assertThrows(CacheException.class,
                () -> StandaloneCodec.decodeIndexedMap(truncatedString));
    }

    @Test
    void standalonePrimitiveArrayVarHandleIoPreservesExactBigEndianWireBytes() {
        int[] ints = new int[]{0x01020304, Integer.MIN_VALUE, -2};
        long[] longs = new long[]{0x0102030405060708L, Long.MIN_VALUE};
        float[] floats = new float[]{-0.0f, Float.intBitsToFloat(0x7FC05678)};

        assertArrayEquals(new byte[]{
                12, 0, 0, 0, 3,
                1, 2, 3, 4, (byte) 0x80, 0, 0, 0, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFE
        }, StandaloneCodec.encodeValueBytes(ints));
        assertArrayEquals(new byte[]{
                13, 0, 0, 0, 2,
                1, 2, 3, 4, 5, 6, 7, 8,
                (byte) 0x80, 0, 0, 0, 0, 0, 0, 0
        }, StandaloneCodec.encodeValueBytes(longs));
        assertArrayEquals(new byte[]{
                14, 0, 0, 0, 2,
                (byte) 0x80, 0, 0, 0, 0x7F, (byte) 0xC0, 0x56, 0x78
        }, StandaloneCodec.encodeValueBytes(floats));

        Map<String, Object> values = new java.util.LinkedHashMap<String, Object>();
        values.put("ints", ints);
        values.put("longs", longs);
        values.put("floats", floats);
        byte[] encoded = StandaloneCodec.encodeMap(values);
        Map<String, Object> decoded = StandaloneCodec.decodeMap(encoded);
        StandaloneCodec.DecodedSnapshot indexed = StandaloneCodec.decodeIndexedMap(encoded);
        assertArrayEquals(ints, (int[]) decoded.get("ints"));
        assertArrayEquals(longs, (long[]) decoded.get("longs"));
        assertArrayEquals(ints, (int[]) indexed.values.get("ints"));
        assertArrayEquals(longs, (long[]) indexed.values.get("longs"));
        float[] decodedFloats = (float[]) decoded.get("floats");
        for (int i = 0; i < floats.length; i++) {
            assertEquals(Float.floatToRawIntBits(floats[i]),
                    Float.floatToRawIntBits(decodedFloats[i]));
        }

        byte[] truncatedArray = new byte[]{
                0, 0, 0, 1, 0, 0, 0, 1, 'x', 12, 0, 0, 0, 2, 1, 2, 3, 4
        };
        assertThrows(CacheException.class, () -> StandaloneCodec.decodeMap(truncatedArray));
        assertThrows(CacheException.class,
                () -> StandaloneCodec.decodeIndexedMap(truncatedArray));
    }

    @Test
    void standaloneValueExactSizedEncodingMatchesDefaultAndRejectsWrongLengths() {
        String value = repeat('p', 4096);
        int expectedLength = StandaloneCodec.measureStandaloneValueSize(value);

        byte[] defaultEncoded = StandaloneCodec.encodeValueBytes(value);
        byte[] exactEncoded = StandaloneCodec.encodeValueBytes(value, expectedLength);

        assertEquals(expectedLength, exactEncoded.length);
        assertArrayEquals(defaultEncoded, exactEncoded);
        assertThrows(CacheException.class,
                () -> StandaloneCodec.encodeValueBytes(value, expectedLength - 1));
        assertThrows(CacheException.class,
                () -> StandaloneCodec.encodeValueBytes(value, expectedLength + 1));
    }

    @Test
    void diskBackedStandaloneUpdatesPreserveSortedKeyOrderAcrossResizeBoundaries() throws Exception {
        File directory = new File(temporaryRoot, "standalone-linked-hash-capacity");
        String original = repeat('a', 1200);
        try (Cache cache = Clorine.create(directory, new CacheConfig(4096, 8192, 2048))) {
            for (int i = 0; i < 900; i++) {
                cache.put(String.format("standalone-%04d", i), original);
            }
            cache.flushAsync().get();

            cache.put("standalone-0450", repeat('b', 1200));
            cache.put("standalone-0900", original);
            cache.flushAsync().get();
        }

        try (Cache reopened = Clorine.create(directory, new CacheConfig(4096, 8192, 2048))) {
            assertEquals(repeat('b', 1200), reopened.get("standalone-0450", String.class));
            assertEquals(original, reopened.get("standalone-0900", String.class));
            assertEquals(original, reopened.get("standalone-0899", String.class));
        }
    }


    @Test
    void standaloneFlushBoundaryPinsQueuedSnapshotBeforeLaterMutations() throws Exception {
        File directory = new File(temporaryRoot, "standalone-flush-snapshot-boundary");
        try (Cache cache = Clorine.create(directory, new CacheConfig(4096, 8192, 2048))) {
            cache.put("epoch-key", "value-before-flush");
            Future<Void> firstFlush = cache.flushAsync();

            // This write belongs to the next flush epoch and changes the encoded payload length.
            // The first queued task must retain the pre-flush namespace rather than observing it.
            cache.put("epoch-key", "value-after-flush-with-a-different-encoded-length");
            firstFlush.get();
            cache.flushAsync().get();
            assertEquals("value-after-flush-with-a-different-encoded-length",
                    cache.get("epoch-key", String.class));
        }

        try (Cache reopened = Clorine.create(directory, new CacheConfig(4096, 8192, 2048))) {
            assertEquals("value-after-flush-with-a-different-encoded-length",
                    reopened.get("epoch-key", String.class));
        }
    }

    @Test
    void smallPinnedStandaloneSnapshotUsesOneTimeMapCopyInsteadOfUndoLogging() throws Exception {
        File directory = new File(temporaryRoot, "standalone-small-snapshot-copy-on-write");
        try (Cache cache = Clorine.create(directory, new CacheConfig(8192, 16384, 2048))) {
            for (int i = 0; i < 64; i++) {
                cache.put("small-base-" + i, "value-" + i);
            }
            cache.flushAsync().get();
            Future<Void> boundaryFlush;
            ReentrantReadWriteLock lifecycle = (ReentrantReadWriteLock) readField(cache, "lifecycleLock");
            lifecycle.readLock().lock();
            try {
                synchronized (readField(cache, "lock")) {
                    cache.put("small-trigger", "before-boundary");
                    Object pinnedBase = readField(readField(cache, "standalone"), "values");
                    boundaryFlush = cache.flushAsync();
                    Object holder = readField(readField(cache, "standalone"), "pendingSnapshotHolder");
                    Object snapshot = readField(holder, "snapshotView");
                    Object undoLayer = readField(snapshot, "undoLayer");
                    Object namespace = readField(readField(cache, "standalone"), "namespace");
                    assertFalse(((List<?>) readField(namespace, "liveBaseSnapshots")).isEmpty());
                    cache.put("small-after-boundary", "after-boundary");
                    assertTrue((Boolean) readField(undoLayer, "frozen"),
                            "copy-on-write must publish a frozen snapshot base");
                    assertEquals("before-boundary", ((Map<?, ?>) snapshot).get("small-trigger"));
                    @SuppressWarnings("unchecked")
                    Map<String, Object> typedSnapshot = (Map<String, Object>) snapshot;
                    ReentrantLock[] keyLocks = (ReentrantLock[]) readField(cache, "keyMutationLocks");
                    assertEquals("before-boundary", snapshotValueWhileStripeIsLocked(
                            typedSnapshot, "small-trigger", keyLocks[testKeyStripe("small-trigger")]));
                    assertNotSame(pinnedBase, readField(readField(cache, "standalone"), "values"),
                            "small namespaces should freeze the pinned map once rather than allocate undo records");
                }
            } finally {
                lifecycle.readLock().unlock();
            }
            boundaryFlush.get();
            cache.flushAsync().get();
            assertEquals("before-boundary", cache.get("small-trigger", String.class));
            assertEquals("after-boundary", cache.get("small-after-boundary", String.class));
        }

        try (Cache reopened = Clorine.create(directory, new CacheConfig(8192, 16384, 2048))) {
            assertEquals("before-boundary", reopened.get("small-trigger", String.class));
            assertEquals("after-boundary", reopened.get("small-after-boundary", String.class));
        }
    }

    @Test
    void pinnedPersistentMutationUsesDeltaWithoutReplacingBaseNamespace() throws Exception {
        File directory = new File(temporaryRoot, "standalone-delta-copy-on-write");
        try (Cache cache = Clorine.create(directory, new CacheConfig(8192, 16384, 2048))) {
            for (int i = 0; i < 2048; i++) {
                cache.put(String.format("base-%04d", i), "value-" + i);
            }
            cache.flushAsync().get();

            Future<Void> boundaryFlush;
            ReentrantReadWriteLock lifecycle = (ReentrantReadWriteLock) readField(cache, "lifecycleLock");
            lifecycle.readLock().lock();
            try {
                synchronized (readField(cache, "lock")) {
                    cache.put("snapshot-trigger", "before-boundary");
                    Object baseNamespace = readField(readField(cache, "standalone"), "values");
                    boundaryFlush = cache.flushAsync();
                    Object namespace = readField(readField(cache, "standalone"), "namespace");
                    assertFalse(((List<?>) readField(namespace, "liveBaseSnapshots")).isEmpty());
                    // flushAsync freezes the queued snapshot synchronously. A subsequent mutation
                    // must enter the undo layer rather than cloning the 2,048-entry base namespace.
                    cache.put("after-boundary", "after-boundary-value");
                    assertSame(baseNamespace, readField(readField(cache, "standalone"), "values"),
                            "a large pinned snapshot must not trigger a full base-map copy");
                }
            } finally {
                lifecycle.readLock().unlock();
            }
            boundaryFlush.get();
            cache.flushAsync().get();

            @SuppressWarnings("unchecked")
            Map<String, Object> liveNamespace = (Map<String, Object>) readField(readField(cache, "standalone"), "values");
            assertEquals(2050, liveNamespace.size(), "released snapshots must retire removal tombstones");
            assertEquals("before-boundary", cache.get("snapshot-trigger", String.class));
            assertEquals("after-boundary-value", cache.get("after-boundary", String.class));
            assertEquals("value-2047", cache.get("base-2047", String.class));
        }

        try (Cache reopened = Clorine.create(directory, new CacheConfig(8192, 16384, 2048))) {
            assertEquals("before-boundary", reopened.get("snapshot-trigger", String.class));
            assertEquals("after-boundary-value", reopened.get("after-boundary", String.class));
            assertEquals("value-2047", reopened.get("base-2047", String.class));
        }
    }

    @Test
    void largeStandaloneSnapshotReadsUseOnlyMutatedStripes() throws Exception {
        File directory = new File(temporaryRoot, "standalone-snapshot-dirty-stripes");
        try (Cache cache = Clorine.create(directory, new CacheConfig(8192, 16384, 2048))) {
            for (int i = 0; i < 1200; i++) {
                cache.put("large-" + i, "value-" + i);
            }
            cache.flushAsync().get();

            ReentrantReadWriteLock lifecycle = (ReentrantReadWriteLock) readField(cache, "lifecycleLock");
            Object stateLock = readField(cache, "lock");
            Map<String, Object> snapshot;
            Object undoLayer;
            String untouchedKey = null;
            int firstStripe = testKeyStripe("large-1");
            int secondStripe = testKeyStripe("large-2");
            int insertedStripe = testKeyStripe("snapshot-post-boundary");
            lifecycle.readLock().lock();
            try {
                synchronized (stateLock) {
                    cache.put("snapshot-trigger", "boundary-value");
                    Object standalone = readField(cache, "standalone");
                    Object holder = readField(standalone, "pendingSnapshotHolder");
                    Method pin = standalone.getClass().getDeclaredMethod(
                            "pinSnapshotLocked", holder.getClass());
                    pin.setAccessible(true);
                    @SuppressWarnings("unchecked")
                    Map<String, Object> pinned = (Map<String, Object>) pin.invoke(standalone, holder);
                    snapshot = pinned;
                    undoLayer = readField(snapshot, "undoLayer");
                    assertFalse((Boolean) readField(undoLayer, "frozen"));

                    cache.put("large-1", "changed-value");
                    cache.remove("large-2");
                    cache.put("snapshot-post-boundary", "new-value");

                    assertEquals("value-1", snapshot.get("large-1"));
                    assertEquals("value-2", snapshot.get("large-2"));
                    assertNull(snapshot.get("snapshot-post-boundary"));
                    assertEquals(1, ((Integer) readField(undoLayer, "mutated")).intValue());

                    AtomicIntegerArray dirtyStripes =
                            (AtomicIntegerArray) readField(undoLayer, "mutatedStripes");
                    assertEquals(1, dirtyStripes.get(firstStripe));
                    assertEquals(1, dirtyStripes.get(secondStripe));
                    assertEquals(1, dirtyStripes.get(insertedStripe));
                    for (int i = 3; i < 1200; i++) {
                        String candidate = "large-" + i;
                        int stripe = testKeyStripe(candidate);
                        if (stripe != firstStripe && stripe != secondStripe && stripe != insertedStripe) {
                            untouchedKey = candidate;
                            assertEquals(0, dirtyStripes.get(stripe));
                            break;
                        }
                    }
                    assertNotNull(untouchedKey, "fixture must include an untouched mutation stripe");
                    assertEquals("value-" + untouchedKey.substring("large-".length()),
                            snapshot.get(untouchedKey));
                    ReentrantLock[] keyLocks = (ReentrantLock[]) readField(cache, "keyMutationLocks");
                    assertEquals("value-" + untouchedKey.substring("large-".length()),
                            snapshotValueWhileStripeIsLocked(snapshot, untouchedKey,
                                    keyLocks[testKeyStripe(untouchedKey)]));
                }
            } finally {
                lifecycle.readLock().unlock();
            }

            cache.flushAsync().get();
            assertEquals("changed-value", cache.get("large-1", String.class));
            assertNull(cache.get("large-2", Object.class));
            assertEquals("new-value", cache.get("snapshot-post-boundary", String.class));
        }
    }

    private static Object snapshotValueWhileStripeIsLocked(Map<String, Object> snapshot,
                                                              String key, ReentrantLock keyLock)
            throws Exception {
        CountDownLatch lockAcquired = new CountDownLatch(1);
        CountDownLatch releaseLock = new CountDownLatch(1);
        Thread lockHolder = new Thread(() -> {
            keyLock.lock();
            try {
                lockAcquired.countDown();
                releaseLock.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                keyLock.unlock();
            }
        }, "clorine-snapshot-stripe-holder");
        lockHolder.start();
        FutureTask<Object> read = new FutureTask<>(() -> snapshot.get(key));
        Thread reader = new Thread(read, "clorine-snapshot-stripe-reader");
        try {
            assertTrue(lockAcquired.await(5, TimeUnit.SECONDS),
                    "test thread did not acquire the key stripe");
            reader.start();
            return read.get(1, TimeUnit.SECONDS);
        } finally {
            releaseLock.countDown();
            lockHolder.join(5000);
            if (reader.getState() != Thread.State.NEW) {
                reader.join(5000);
            }
        }
    }

    private static int testKeyStripe(String key) {
        int hash = key.hashCode();
        hash ^= hash >>> 16;
        return hash & 63;
    }

    @Test
    void clearedStandaloneSnapshotGenerationBecomesFrozen() throws Exception {
        File directory = new File(temporaryRoot, "standalone-snapshot-detached-generation");
        try (Cache cache = Clorine.create(directory, new CacheConfig(8192, 16384, 2048))) {
            for (int i = 0; i < 1200; i++) {
                cache.put("detached-" + i, "value-" + i);
            }
            cache.flushAsync().get();

            ReentrantReadWriteLock lifecycle = (ReentrantReadWriteLock) readField(cache, "lifecycleLock");
            Object stateLock = readField(cache, "lock");
            lifecycle.writeLock().lock();
            try {
                synchronized (stateLock) {
                    cache.put("detached-boundary", "boundary-value");
                    Object standalone = readField(cache, "standalone");
                    Object holder = readField(standalone, "pendingSnapshotHolder");
                    Method pin = standalone.getClass().getDeclaredMethod(
                            "pinSnapshotLocked", holder.getClass());
                    pin.setAccessible(true);
                    @SuppressWarnings("unchecked")
                    Map<String, Object> snapshot = (Map<String, Object>) pin.invoke(standalone, holder);
                    Object undoLayer = readField(snapshot, "undoLayer");
                    cache.put("detached-1", "new-live-value");
                    assertFalse((Boolean) readField(undoLayer, "frozen"));

                    // clear() is reentrant for the owning writer thread. It replaces the live
                    // namespace while the test still holds the monitor, preventing the writer
                    // from releasing this snapshot before its detached-generation state is checked.
                    cache.clear();
                    assertTrue((Boolean) readField(undoLayer, "frozen"),
                            "clear must freeze all views backed by the detached namespace");
                    assertEquals("value-1", snapshot.get("detached-1"));
                }
            } finally {
                lifecycle.writeLock().unlock();
            }

            cache.flushAsync().get();
            assertNull(cache.get("detached-1", Object.class));
        }
    }

    @Test
    void standaloneDeltaLayersPreserveOverridesRemovalsAndMultipleFlushEpochs() throws Exception {
        File directory = new File(temporaryRoot, "standalone-delta-multiple-flush-epochs");
        try (Cache cache = Clorine.create(directory, new CacheConfig(8192, 16384, 2048))) {
            for (int i = 0; i < 1200; i++) {
                cache.put(String.format("seed-%04d", i), "seed-value-" + i);
            }
            cache.flushAsync().get();

            cache.put("seed-0001", "overridden-in-epoch-two");
            cache.remove("seed-0002");
            Future<Void> secondEpoch = cache.flushAsync();

            cache.put("epoch-three-new", Map.of("z", "last", "a", Map.of("nested", 42)));
            cache.put("seed-0001", "overridden-again-in-epoch-three");
            cache.remove("seed-0003");
            Future<Void> thirdEpoch = cache.flushAsync();

            cache.put("after-third-epoch", "latest");
            secondEpoch.get();
            thirdEpoch.get();
            cache.flushAsync().get();

            @SuppressWarnings("unchecked")
            Map<String, Object> liveNamespace = (Map<String, Object>) readField(readField(cache, "standalone"), "values");
            assertEquals(1200, liveNamespace.size(), "released snapshots must retire removed-key tombstones");
            assertEquals("overridden-again-in-epoch-three", cache.get("seed-0001", String.class));
            assertNull(cache.get("seed-0002", Object.class));
            assertNull(cache.get("seed-0003", Object.class));
            assertEquals(Map.of("a", Map.of("nested", 42), "z", "last"),
                    cache.get("epoch-three-new", Map.class));
            assertEquals("latest", cache.get("after-third-epoch", String.class));
        }

        try (Cache reopened = Clorine.create(directory, new CacheConfig(8192, 16384, 2048))) {
            assertEquals("overridden-again-in-epoch-three", reopened.get("seed-0001", String.class));
            assertNull(reopened.get("seed-0002", Object.class));
            assertNull(reopened.get("seed-0003", Object.class));
            assertEquals(Map.of("a", Map.of("nested", 42), "z", "last"),
                    reopened.get("epoch-three-new", Map.class));
            assertEquals("latest", reopened.get("after-third-epoch", String.class));
            assertEquals("seed-value-1199", reopened.get("seed-1199", String.class));
        }
    }

    @Test
    void queuedStandaloneSnapshotCoalescingDoesNotExhaustPendingOperationCapacity() throws Exception {
        File directory = new File(temporaryRoot, "standalone-coalescing-capacity");
        int queueCapacity = 64;
        try (Cache cache = Clorine.create(directory, new CacheConfig(4096, 8192, queueCapacity))) {
            // Stall the standalone worker so every accepted snapshot remains queued and
            // coalescing decides capacity. The current implementation removes superseded
            // queued snapshots, so the configured pending-operation bound is not consumed
            // by work that will never run.
            Object coordinator = readField(cache, "diskCoordinator");
            java.lang.reflect.Field executorField = coordinator.getClass()
                    .getDeclaredField("standaloneExecutor");
            executorField.setAccessible(true);
            java.util.concurrent.ThreadPoolExecutor standaloneExecutor =
                    (java.util.concurrent.ThreadPoolExecutor) executorField.get(coordinator);
            CountDownLatch workerBlocked = new CountDownLatch(1);
            CountDownLatch releaseWorker = new CountDownLatch(1);
            standaloneExecutor.execute(() -> {
                workerBlocked.countDown();
                try {
                    releaseWorker.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(workerBlocked.await(5, TimeUnit.SECONDS));

            try {
                for (int i = 0; i < queueCapacity; i++) {
                    cache.put(String.format("queued-%04d", i), "value-" + i);
                }
                cache.put("queued-0063", "final-value");
                assertEquals(1, standaloneExecutor.getQueue().size(),
                        "Only the newest coalescible snapshot may remain queued");
                // Before this fix, the queue-full check below failed after exactly
                // queueCapacity accepted standalone puts.
                Future<Void> flush = cache.flushAsync();
                releaseWorker.countDown();
                flush.get(10, TimeUnit.SECONDS);
            } finally {
                releaseWorker.countDown();
            }
            assertEquals("final-value", cache.get("queued-0063", String.class));
        }

        try (Cache reopened = Clorine.create(directory, new CacheConfig(4096, 8192, queueCapacity))) {
            assertEquals("final-value", reopened.get("queued-0063", String.class));
            assertEquals("value-0", reopened.get("queued-0000", String.class));
        }
    }

    @Test
    void flushAndClearAreAcceptedAfterExactlyTheConfiguredPendingOperationLimit() throws Exception {
        File directory = new File(temporaryRoot, "standalone-pending-limit-flush");
        int queueCapacity = 512;
        try (Cache cache = Clorine.create(directory, new CacheConfig(4096, 16384, queueCapacity))) {
            Object coordinator = readField(cache, "diskCoordinator");
            java.lang.reflect.Field executorField = coordinator.getClass()
                    .getDeclaredField("standaloneExecutor");
            executorField.setAccessible(true);
            java.util.concurrent.ThreadPoolExecutor standaloneExecutor =
                    (java.util.concurrent.ThreadPoolExecutor) executorField.get(coordinator);
            CountDownLatch workerBlocked = new CountDownLatch(1);
            CountDownLatch releaseWorker = new CountDownLatch(1);
            standaloneExecutor.execute(() -> {
                workerBlocked.countDown();
                try {
                    releaseWorker.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(workerBlocked.await(5, TimeUnit.SECONDS));
            try {
                for (int i = 0; i < queueCapacity; i++) {
                    cache.put("pending-" + i, "value-" + i);
                }
                // Exactly queueCapacity accepted puts must not exhaust the capacity that
                // coalescing has already released.
                Future<Void> flush = cache.flushAsync();
                releaseWorker.countDown();
                flush.get(10, TimeUnit.SECONDS);

                CountDownLatch secondBlocked = new CountDownLatch(1);
                CountDownLatch releaseSecond = new CountDownLatch(1);
                standaloneExecutor.execute(() -> {
                    secondBlocked.countDown();
                    try {
                        releaseSecond.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertTrue(secondBlocked.await(5, TimeUnit.SECONDS));
                try {
                    for (int i = 0; i < queueCapacity; i++) {
                        cache.put("clear-pending-" + i, "value-" + i);
                    }
                    // clear() queues a multi-part barrier; it must also be accepted.
                    cache.clear();
                } finally {
                    releaseSecond.countDown();
                }
            } finally {
                releaseWorker.countDown();
            }
            cache.flushAsync().get(10, TimeUnit.SECONDS);
            assertNull(cache.get("pending-0", Object.class));
        }
    }

    @Test
    void defersCoalescedStandaloneSnapshotsAndPersistsLatestState() throws Exception {
        File directory = new File(temporaryRoot, "standalone-coalesced-snapshots");
        try (Cache cache = Clorine.create(directory, new CacheConfig(4096, 8192, 2048))) {
            for (int i = 0; i < 160; i++) {
                cache.put(String.format("batch-%04d", i), "value-" + i);
            }
            cache.flushAsync().get();

            for (int i = 0; i < 120; i++) {
                cache.put(String.format("added-%04d", i), "pending-" + i);
            }
            cache.put("added-0060", Map.of("z", "last", "a", Map.of("nested", 42)));
            cache.remove("batch-0030");
            cache.flushAsync().get();

            assertNull(cache.get("batch-0030", Object.class));
            assertEquals(Map.of("a", Map.of("nested", 42), "z", "last"),
                    cache.get("added-0060", Map.class));
            assertEquals("pending-119", cache.get("added-0119", String.class));
        }

        try (Cache reopened = Clorine.create(directory, new CacheConfig(4096, 8192, 2048))) {
            assertNull(reopened.get("batch-0030", Object.class));
            assertEquals("pending-119", reopened.get("added-0119", String.class));
            assertEquals(Map.of("a", Map.of("nested", 42), "z", "last"),
                    reopened.get("added-0060", Map.class));
        }
    }

    @Test
    void indexedStandaloneSnapshotsRemainPatchableAfterDeferredEncoding() throws Exception {
        File directory = new File(temporaryRoot, "standalone-indexed-snapshots");
        String original = repeat('x', 1200);
        String sameLength = repeat('y', 1200);
        String secondSameLength = repeat('z', 1200);
        try (Cache cache = Clorine.create(directory, new CacheConfig(8192, 16384, 2048))) {
            for (int i = 0; i < 1000; i++) {
                cache.put(String.format("bulk-%04d", i), original);
            }
            cache.flushAsync().get();

            Map<?, ?> initialRanges = standaloneValueRanges(cache);
            assertTrue(initialRanges.containsKey("bulk-0000"),
                    "Deferred encoding must publish value offsets after the initial snapshot is durable");
            assertTrue(initialRanges.containsKey("bulk-0999"));

            // A full snapshot needs a temporary file under directory/temporary. By making that
            // directory unavailable, this proves the same-size mutation uses the indexed patch path
            // rather than silently falling back to a complete snapshot rewrite.
            try (BlockedSnapshotWriteFile blocked = blockStandaloneSnapshotWrites(directory)) {
                assertTrue(blocked.isBlocked());
                cache.put("bulk-0000", sameLength);
                cache.flushAsync().get();
            }
            assertTrue(standaloneValueRanges(cache).containsKey("bulk-0000"),
                    "A successful in-place patch must retain the indexed value range");
            assertEquals(sameLength, cache.get("bulk-0000", String.class));

            // Changing an encoded value's size and removing another entry forces a full indexed
            // snapshot rewrite. The newly persisted snapshot must publish fresh offsets.
            cache.put("bulk-0001", original + "changed-size");
            cache.remove("bulk-0002");
            cache.flushAsync().get();

            Map<?, ?> rewrittenRanges = standaloneValueRanges(cache);
            assertTrue(rewrittenRanges.containsKey("bulk-0000"),
                    "The rewritten snapshot must rebuild offsets for unchanged values");
            assertTrue(rewrittenRanges.containsKey("bulk-0001"),
                    "The rewritten snapshot must index the size-changed value");
            assertFalse(rewrittenRanges.containsKey("bulk-0002"),
                    "Removed values must not retain stale offsets");
            assertTrue(rewrittenRanges.containsKey("bulk-0999"));

            // Prove that the rebuilt post-rewrite index is usable: a subsequent same-size update
            // must succeed even while full-snapshot temporary-file creation is deliberately blocked.
            try (BlockedSnapshotWriteFile blocked = blockStandaloneSnapshotWrites(directory)) {
                assertTrue(blocked.isBlocked());
                cache.put("bulk-0000", secondSameLength);
                cache.flushAsync().get();
            }
            assertTrue(standaloneValueRanges(cache).containsKey("bulk-0000"),
                    "The post-rewrite snapshot must remain patchable");
            assertEquals(secondSameLength, cache.get("bulk-0000", String.class));
            assertEquals(original + "changed-size", cache.get("bulk-0001", String.class));
            assertNull(cache.get("bulk-0002", Object.class));
        }

        try (Cache reopened = Clorine.create(directory, new CacheConfig(8192, 16384, 2048))) {
            assertEquals(secondSameLength, reopened.get("bulk-0000", String.class));
            assertEquals(original + "changed-size", reopened.get("bulk-0001", String.class));
            assertNull(reopened.get("bulk-0002", Object.class));
            assertEquals(original, reopened.get("bulk-0999", String.class));
        }
    }

    private static Object memoryTierWriterState(MemoryTier tier)
            throws ReflectiveOperationException {
        return readField(tier, "writerState");
    }

    private static Object readField(Object target, String fieldName)
            throws ReflectiveOperationException {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.get(target);
    }

    private static Map<?, ?> standaloneValueRanges(Cache cache) throws ReflectiveOperationException {
        Object standalone = readField(cache, "standalone");
        return (Map<?, ?>) readField(standalone, "valueRanges");
    }

    private static BlockedSnapshotWriteFile blockStandaloneSnapshotWrites(File directory)
            throws Exception {
        return new BlockedSnapshotWriteFile(directory);
    }

    /** Blocks the next full-snapshot temp filename while leaving patch-journal filenames usable. */
    private static final class BlockedSnapshotWriteFile implements AutoCloseable {
        private final File blockedPath;

        private BlockedSnapshotWriteFile(File cacheDirectory) throws Exception {
            File temporaryDirectory = new File(cacheDirectory, "temporary");
            Field counterField = StandaloneFile.class.getDeclaredField("TEMP_COUNTER");
            counterField.setAccessible(true);
            long nextCounter = ((AtomicLong) counterField.get(null)).get() + 1L;
            blockedPath = new File(temporaryDirectory,
                    "standalone-" + nextCounter + ".tmp");
            if (blockedPath.exists() || !blockedPath.mkdir()) {
                throw new java.io.IOException("Unable to block next standalone snapshot temp file");
            }
        }

        private boolean isBlocked() {
            return blockedPath.isDirectory();
        }

        @Override
        public void close() throws java.io.IOException {
            if (!blockedPath.delete()) {
                throw new java.io.IOException("Unable to remove standalone snapshot temp-file blocker");
            }
        }
    }

    @Test
    void persistsReopensAndPromotesDiskValues() throws Exception {
        File directory = new File(temporaryRoot, "cache");
        try (Cache cache = Clorine.create(directory)) {
            User user = new User("Ada", 37);
            cache.put("user:1", user);
            cache.flushAsync().get();
        }

        try (Cache reopened = Clorine.create(directory)) {
            User restored = reopened.get("user:1", User.class);
            assertNotNull(restored);
            assertEquals("Ada", restored.name);
            assertEquals(37, restored.age);
            assertSame(restored, reopened.get("user:1", User.class));
        }
    }

    @Test
    void synchronousL2GetObservesAnEarlierPendingWrite() throws Exception {
        try (Cache cache = Clorine.create(new File(temporaryRoot, "pending-write-get"),
                new CacheConfig(1, 4096))) {
            cache.put("hot", new LargeTiny(1));
            cache.flushAsync().get();

            cache.put("hot", new LargeTiny(2));
            assertEquals(2, cache.get("hot", LargeTiny.class).v);
            cache.flushAsync().get();
        }
    }

    @Test
    void coalescesQueuedWritesForTheSameKeyAndPersistsLatestValue() throws Exception {
        File directory = new File(temporaryRoot, "coalesced-writes");
        try (Cache cache = Clorine.create(directory, new CacheConfig(1, 1024))) {
            for (int i = 0; i < 64; i++) {
                cache.put("hot", new LargeTiny(i));
            }
            cache.flushAsync().get();
        }

        try (Cache reopened = Clorine.create(directory, new CacheConfig(1, 1024))) {
            assertEquals(63, reopened.get("hot", LargeTiny.class).v);
        }
    }

    @Test
    void queuedDiskReadPreventsAnEarlierWriteFromBeingCoalesced() throws Exception {
        try (Cache cache = Clorine.create(new File(temporaryRoot, "read-write-barrier"),
                new CacheConfig(1, 1024))) {
            cache.put("hot", new LargeTiny(1));
            Future<LargeTiny> readBeforeSecondWrite = cache.getAsync("hot", LargeTiny.class);
            cache.put("hot", new LargeTiny(2));

            // The read is ordered after write #1 and before write #2 on the disk worker.
            assertEquals(1, readBeforeSecondWrite.get().v);
            cache.flushAsync().get();
            assertEquals(2, cache.get("hot", LargeTiny.class).v);
        }
    }

    @Test
    void flushBarrierSeparatesWriteCoalescingEpochs() throws Exception {
        File directory = new File(temporaryRoot, "flush-write-barrier");
        try (Cache cache = Clorine.create(directory, new CacheConfig(1, 1024))) {
            cache.put("hot", new LargeTiny(1));
            Future<Void> firstFlush = cache.flushAsync();
            cache.put("hot", new LargeTiny(2));
            firstFlush.get();
            cache.flushAsync().get();
        }

        try (Cache reopened = Clorine.create(directory, new CacheConfig(1, 1024))) {
            assertEquals(2, reopened.get("hot", LargeTiny.class).v);
        }
    }

    @Test
    @SuppressWarnings("try") // Explicit close is required to assert closed-cache behavior.
    void supportsAsyncGetRemoveClearFlushAndClose() throws Exception {
        try (Cache cache = Clorine.create(new File(temporaryRoot, "ops"))) {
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
    }

    @Test
    void replacesExistingValueAndEnforcesLiveKeyType() throws Exception {
        File directory = new File(temporaryRoot, "replace");
        try (Cache cache = Clorine.create(directory)) {
            cache.put("same-key", new User("before", 1));
            cache.flushAsync().get();
            cache.put("same-key", new User("after", 2));
            cache.flushAsync().get();
            assertEquals("after", cache.get("same-key", User.class).name);
            assertThrows(CacheException.class, () -> cache.get("same-key", Tiny.class));
        }

        try (Cache reopened = Clorine.create(directory)) {
            assertEquals("after", reopened.get("same-key", User.class).name);
        }
    }

    @Test
    void startupRemovesStaleTemporaryFilesAndEnforcesDiskCapacity() throws Exception {
        File directory = new File(temporaryRoot, "startup-recovery");
        try (Cache initial = Clorine.create(directory, new CacheConfig(1, 3))) {
            initial.put("a", new SizedTiny(1, 700));
            initial.put("b", new SizedTiny(2, 700));
            initial.flushAsync().get();
        }

        File aFile = cacheFile(directory, "a");
        File bFile = cacheFile(directory, "b");
        assertTrue(aFile.setLastModified(EARLIER_TEST_MTIME_MILLIS));
        assertTrue(bFile.setLastModified(LATER_TEST_MTIME_MILLIS));
        File stale = new File(new File(directory, "temporary"), "stale.tmp");
        assertTrue(stale.createNewFile());

        try (Cache cache = Clorine.create(directory, new CacheConfig(1, 1))) {
            assertFalse(stale.exists());
            assertFalse(aFile.exists());
            assertTrue(bFile.exists());
            assertEquals(2, cache.get("b", SizedTiny.class).v);
        }
    }

    @Test
    void respectsLayerCapacitiesAndKeepsMemoryOnlyValues() throws Exception {
        File directory = new File(temporaryRoot, "memory-only");
        try (Cache cache = Clorine.create(directory, new CacheConfig(1024, 1))) {
            String memoryName = "memory" + repeat('x', 2048);
            cache.put("k", new User(memoryName, 9));
            cache.flushAsync().get();
            assertEquals(memoryName, cache.get("k", User.class).name);
            assertEquals(0, clorFiles(directory).length);
        }
    }

    @Test
    void memoryCapacityUsesEncodedPayloadWeightsRatherThanHeapFootprint() {
        CacheConfig config = new CacheConfig(10L, 1L);
        int count = 1_000;
        int encodedWeight = PayloadCodec.measureEncodedSize(
                new Tiny(0), ModelFactory.metadata(Tiny.class));
        assertTrue((long) encodedWeight * count < config.maxMemoryBytes());

        try (Cache cache = Clorine.createMemoryOnly(config)) {
            for (int i = 0; i < count; i++) {
                cache.put("tiny-" + i, new Tiny(i));
            }
            // All values fit by their encoded payload weights. This contract deliberately does
            // not claim that the retained object graph or total JVM heap is limited to 10 KiB.
            for (int i = 0; i < count; i++) {
                Tiny restored = cache.get("tiny-" + i, Tiny.class);
                assertNotNull(restored, "encoded-weight admission lost tiny-" + i);
                assertEquals(i, restored.v);
            }
        }
    }

    @Test
    void rejectsEntryThatFitsNeitherLayerWithoutReplacingPriorValue() {
        try (Cache cache = Clorine.create(new File(temporaryRoot, "capacity"),
                new CacheConfig(1, 1))) {
            cache.put("k", new User("old", 1));
            assertThrows(CacheException.class,
                    () -> cache.put("k", new User(repeat('x', 2048), 2)));
            assertEquals("old", cache.get("k", User.class).name);
        }
    }

    @Test
    void flushReportsAcceptedAsynchronousWriteFailures() throws Exception {
        File directory = new File(temporaryRoot, "async-failure");
        File entries = new File(directory, "entries");
        assertTrue(entries.mkdirs());
        File targetDirectory = cacheFile(directory, "blocked");
        assertTrue(targetDirectory.mkdir());

        try (Cache cache = Clorine.create(directory, new CacheConfig(1024, 4096))) {
            cache.put("blocked", new Tiny(7));
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> cache.flushAsync().get());
            assertTrue(failure.getCause() instanceof CacheException);
        }
    }

    @Test
    void failedDiskReplacementDoesNotRediscoverPreviousFile() throws Exception {
        File directory = new File(temporaryRoot, "failed-replacement");
        try (Cache cache = Clorine.create(directory, new CacheConfig(1, 4096))) {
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
        }
    }

    @Test
    void removeFailureIsReportedAndRemovedValueStaysHidden() throws Exception {
        File directory = new File(temporaryRoot, "remove-failure");
        File entries = new File(directory, "entries");
        assertTrue(entries.mkdirs());
        File targetDirectory = cacheFile(directory, "blocked-remove");
        assertTrue(targetDirectory.mkdir());
        assertTrue(new File(targetDirectory, "child").createNewFile());
        // Startup intentionally counts only regular .clor files. Add a separate existing
        // entry so remove() takes the disk-delete path for the non-empty directory fixture.
        assertTrue(new File(entries, "existing-entry.clor").createNewFile());

        try (Cache cache = Clorine.create(directory)) {
            cache.remove("blocked-remove");
            assertNull(cache.get("blocked-remove", Tiny.class));
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> cache.flushAsync().get());
            assertTrue(failure.getCause() instanceof CacheException);
            assertTrue(targetDirectory.exists());
        }
    }

    @Test
    void acceptsMaximumKeyAndRejectsLongerUtf8Keys() {
        try (Cache cache = Clorine.create(new File(temporaryRoot, "key-limits"))) {
            String maximum = repeat('k', 1024);
            cache.put(maximum, new Tiny(1));
            assertEquals(1, cache.get(maximum, Tiny.class).v);
            assertThrows(CacheException.class,
                    () -> cache.put(repeat('k', 1025), new Tiny(2)));
            assertThrows(CacheException.class, () -> cache.get(repeat('k', 1025), Tiny.class));
            assertThrows(CacheException.class, () -> cache.get("\uD800", Tiny.class));
            assertThrows(CacheException.class, () -> new CacheConfig(0, 100));
        }
    }

    @Test
    void persistsMaximumLengthInternationalUtf8Key() throws Exception {
        File directory = new File(temporaryRoot, "unicode-key");
        try (Cache cache = Clorine.create(directory, new CacheConfig(1, 4096))) {
            String key = repeat('界', 339) + "🌱éab"; // 1,017 + 4 + 2 + 2 = 1,025 bytes.
            assertThrows(CacheException.class, () -> cache.put(key, new Tiny(11)));

            String maximum = repeat('界', 339) + "🌱éa"; // Exactly 1,024 UTF-8 bytes.
            cache.put(maximum, new Tiny(12));
            cache.flushAsync().get();
            assertEquals(12, cache.get(maximum, Tiny.class).v);
        }
    }

    @Test
    void putRejectsMalformedAndOversizedUnicodeKeys() {
        try (Cache cache = Clorine.createMemoryOnly()) {
            assertThrows(CacheException.class, () -> cache.put("bad\uD800key", new Tiny(1)));
            assertThrows(CacheException.class, () -> cache.put("bad\uDC00key", new Tiny(2)));
            assertThrows(CacheException.class,
                    () -> cache.put(repeat('界', 400), new Tiny(3)));
        }
    }

    @Test
    void l1LookupFastPathStillRejectsInvalidUnicodeAndOversizedUtf8Keys() throws Exception {
        try (Cache cache = Clorine.createMemoryOnly()) {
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
        }
    }

    @Test
    void keyValidationAndUnsupportedModelValuesFailSynchronously() {
        try (Cache cache = Clorine.create(new File(temporaryRoot, "validation"))) {
            assertThrows(CacheException.class, () -> cache.put("", new User("x", 1)));
            assertThrows(CacheException.class, () -> cache.get("x", null));
            assertThrows(CacheException.class, () -> cache.put("x", new UnsupportedModel()));
        }
    }

    @Test
    void deferredLookupKeyValidationPreservesExceptionPrecedence() {
        try (Cache cache = Clorine.createMemoryOnly()) {
            CacheException emptyAndNullType = assertThrows(CacheException.class,
                    () -> cache.get("", null));
            assertEquals("Cache key must not be empty", emptyAndNullType.getMessage());

            String oversizedKey = repeat('x', 1025);
            CacheException oversizedAndNullType = assertThrows(CacheException.class,
                    () -> cache.getAsync(oversizedKey, null));
            assertEquals("Cache key exceeds 1,024 UTF-8 bytes", oversizedAndNullType.getMessage());
        }

        Cache closed = Clorine.createMemoryOnly();
        closed.close();
        CacheException emptyKeyOnClosedCache = assertThrows(CacheException.class,
                () -> closed.get("", Tiny.class));
        assertEquals("Cache key must not be empty", emptyKeyOnClosedCache.getMessage());

        CacheException validKeyOnClosedCache = assertThrows(CacheException.class,
                () -> closed.getAsync("standaloneKey", Tiny.class));
        assertEquals("Clorine cache is closed", validKeyOnClosedCache.getMessage());
    }

    @Test
    void memoryCacheEvictsLeastRecentlyAccessedEntry() throws Exception {
        File directory = new File(temporaryRoot, "memory-lru");
        try (Cache cache = Clorine.create(directory, new CacheConfig(1, 4096))) {
            cache.put("a", new TextValue(repeat('a', 400)));
            cache.put("b", new TextValue(repeat('b', 400)));
            cache.flushAsync().get();

            File aFile = cacheFile(directory, "a");
            File bFile = cacheFile(directory, "b");
            assertTrue(aFile.setLastModified(EARLIER_TEST_MTIME_MILLIS));
            assertTrue(bFile.setLastModified(EARLIER_TEST_MTIME_MILLIS));
            assertEquals(repeat('a', 400), cache.get("a", TextValue.class).value); // Makes a the MRU entry.
            cache.put("c", new TextValue(repeat('c', 400))); // Forces b out of the 1 KiB L1 tier.
            cache.flushAsync().get();
            assertEquals(EARLIER_TEST_MTIME_MILLIS, aFile.lastModified()); // L1 hit did not touch the disk file.
            assertEquals(repeat('b', 400), cache.get("b", TextValue.class).value); // b must be loaded from L2.
            assertTrue(bFile.lastModified() > aFile.lastModified());
        }
    }

    @Test
    void replacingMemoryEntryReusesItsWeightAndPreservesLruOrder() throws Exception {
        File directory = new File(temporaryRoot, "memory-replacement-lru");
        try (Cache cache = Clorine.create(directory, new CacheConfig(1, 4096))) {
            cache.put("a", new TextValue(repeat('x', 350)));
            cache.put("b", new TextValue(repeat('y', 350)));
            cache.flushAsync().get();

            TextValue updated = new TextValue(repeat('z', 700));
            cache.put("a", updated);
            cache.flushAsync().get();

            File aFile = cacheFile(directory, "a");
            File bFile = cacheFile(directory, "b");
            assertTrue(aFile.setLastModified(EARLIER_TEST_MTIME_MILLIS));
            assertTrue(bFile.setLastModified(EARLIER_TEST_MTIME_MILLIS));

            // The larger replacement must subtract the old entry's weight, evict b,
            // and retain a in L1 without touching its disk timestamp on the read.
            assertSame(updated, cache.get("a", TextValue.class));
            assertEquals(EARLIER_TEST_MTIME_MILLIS, aFile.lastModified());
            assertEquals(repeat('y', 350), cache.get("b", TextValue.class).value);
            assertTrue(bFile.lastModified() > EARLIER_TEST_MTIME_MILLIS);
        }
    }

    @Test
    void l2ReadsThrottleFileTimestampRefreshesPerLiveKeyState() throws Exception {
        File directory = new File(temporaryRoot, "l2-refresh-throttle");
        try (Cache cache = Clorine.create(directory, new CacheConfig(1, 4096))) {
            cache.put("hot", new LargeTiny(1));
            cache.flushAsync().get();

            File file = cacheFile(directory, "hot");
            assertTrue(file.setLastModified(EARLIER_TEST_MTIME_MILLIS));
            assertEquals(1, cache.get("hot", LargeTiny.class).v);
            assertTrue(file.lastModified() > EARLIER_TEST_MTIME_MILLIS);

            // A second L2 read inside the refresh interval must not inspect/change the mtime.
            assertTrue(file.setLastModified(EARLIER_TEST_MTIME_MILLIS));
            assertEquals(1, cache.get("hot", LargeTiny.class).v);
            assertEquals(EARLIER_TEST_MTIME_MILLIS, file.lastModified());
        }
    }

    @Test
    void diskCacheEvictsLeastRecentlyModifiedClorFile() throws Exception {
        File directory = new File(temporaryRoot, "disk-lru");
        try (Cache cache = Clorine.create(directory, new CacheConfig(1, 2))) {
            cache.put("a", new SizedTiny(1, 700));
            cache.put("b", new SizedTiny(2, 700));
            cache.flushAsync().get();
            File aFile = cacheFile(directory, "a");
            File bFile = cacheFile(directory, "b");
            assertTrue(aFile.setLastModified(EARLIER_TEST_MTIME_MILLIS));
            assertTrue(bFile.setLastModified(LATER_TEST_MTIME_MILLIS));

            cache.put("c", new SizedTiny(3, 700));
            cache.flushAsync().get();
            assertFalse(aFile.exists());
            assertTrue(bFile.exists());
            assertEquals(2, cache.get("b", SizedTiny.class).v);
            assertEquals(3, cache.get("c", SizedTiny.class).v);
        }
    }

    @Test
    void retainedDiskBackedEvictionStateDoesNotAcquireKeyMutationStripe() throws Exception {
        File directory = new File(temporaryRoot, "retained-eviction-state-fast-path");
        ClorineCache cache = new ClorineCache(directory, new CacheConfig(1L, 3L, 64));
        String key = "retained-evicted-key";
        try {
            cache.put(key, new LargeTiny(1));
            cache.flushAsync().get(10L, TimeUnit.SECONDS);

            @SuppressWarnings("unchecked")
            Map<String, Object> keyStates = (Map<String, Object>) readField(cache, "keyStates");
            Object retainedState = keyStates.get(key);
            assertNotNull(retainedState);
            assertTrue((Boolean) readField(retainedState, "diskVisible"));
            assertNotNull(readField(retainedState, "modelClass"));

            Object cacheLock = readField(cache, "lock");
            MemoryTier memory = (MemoryTier) readField(cache, "memory");
            synchronized (cacheLock) {
                memory.removeEntry(key);
            }
            assertFalse(memory.containsKey(key));

            Method stripeLookup = ClorineCache.class.getDeclaredMethod("keyMutationLock", String.class);
            stripeLookup.setAccessible(true);
            ReentrantLock stripe = (ReentrantLock) stripeLookup.invoke(cache, key);
            Method cleanup = ClorineCache.class.getDeclaredMethod(
                    "cleanupEvictedMemoryKeyLocked", String.class);
            cleanup.setAccessible(true);
            FutureTask<Void> cleanupTask = new FutureTask<Void>(() -> {
                synchronized (cacheLock) {
                    cleanup.invoke(cache, key);
                }
                return null;
            });

            stripe.lock();
            Thread worker = new Thread(cleanupTask, "clorine-retained-eviction-fast-path-test");
            worker.start();
            try {
                cleanupTask.get(5L, TimeUnit.SECONDS);
            } finally {
                stripe.unlock();
            }

            assertSame(retainedState, keyStates.get(key));
        } finally {
            cache.close();
        }
    }

    @Test
    void releasesKeyStateAfterDiskAndMemoryEviction() throws Exception {
        File diskDirectory = new File(temporaryRoot, "disk-state-release");
        try (Cache diskCache = Clorine.create(diskDirectory, new CacheConfig(1, 3))) {
            diskCache.put("a", new LargeTiny(1));
            diskCache.flushAsync().get();
            File aFile = cacheFile(diskDirectory, "a");
            assertTrue(aFile.setLastModified(EARLIER_TEST_MTIME_MILLIS));
            diskCache.put("b", new LargeTiny(2));
            diskCache.flushAsync().get();
            File bFile = cacheFile(diskDirectory, "b");
            assertTrue(bFile.setLastModified(LATER_TEST_MTIME_MILLIS));
            diskCache.put("c", new LargeTiny(3));
            diskCache.flushAsync().get();
            assertFalse(aFile.exists());

            // Once the L2 entry is evicted, its former model type must not remain associated.
            diskCache.put("a", new OtherTiny(3));
            diskCache.flushAsync().get();
            assertEquals(3, diskCache.get("a", OtherTiny.class).v);
        }

        File memoryDirectory = new File(temporaryRoot, "memory-state-release");
        try (Cache memoryCache = Clorine.create(memoryDirectory, new CacheConfig(1, 1))) {
            memoryCache.put("memory-only", new SizedTiny(1, 700));
            memoryCache.put("displacing", new SizedTiny(2, 700));
            memoryCache.flushAsync().get();

            // The earlier entry is displaced from the bounded tiers before its key is reused.
            memoryCache.put("memory-only", new OtherTiny(4));
            assertEquals(4, memoryCache.get("memory-only", OtherTiny.class).v);
        }
    }

    @Test
    void fileStoreInitializationReportsSurvivingPojoEntriesAfterCapacityRepair() throws Exception {
        File directory = new File(temporaryRoot, "entry-presence");
        FileStore fileStore = new FileStore(directory);
        assertFalse(fileStore.initializeDiskUsageAndCheckEntries(8192L, 0L));

        byte[] payload = new byte[32];
        fileStore.write("present", payload, 8192L, null);
        assertTrue(fileStore.initializeDiskUsageAndCheckEntries(8192L, 0L));

        File tinyDirectory = new File(temporaryRoot, "entry-presence-evicted");
        FileStore tinyStore = new FileStore(tinyDirectory);
        tinyStore.write("evicted", payload, 8192L, null);
        assertFalse(tinyStore.initializeDiskUsageAndCheckEntries(0L, 0L));
    }

    @Test
    void freshPersistentCacheMissesAndMissingRemovesAvoidDiskEntries() throws Exception {
        File directory = new File(temporaryRoot, "fresh-empty-misses");
        try (Cache cache = Clorine.create(directory, new CacheConfig(1024, 8192, 256))) {
            assertNull(cache.get("missing-sync", User.class));
            assertNull(cache.getAsync("missing-async", User.class).get());
            cache.remove("missing-remove");
            cache.flushAsync().get();
            assertEquals(0, clorFiles(directory).length);

            cache.put("written", new User("present", 7));
            cache.flushAsync().get();
            assertEquals(1, clorFiles(directory).length);
            assertEquals("present", cache.get("written", User.class).name);

            cache.clear();
            cache.flushAsync().get();
            assertNull(cache.get("after-clear", User.class));
            assertNull(cache.getAsync("after-clear-async", User.class).get());
            cache.remove("after-clear-remove");
            cache.flushAsync().get();
            assertEquals(0, clorFiles(directory).length);
        }
    }

    @Test
    void reopeningDoesNotLoadAllEntriesEagerlyAndIgnoresOtherExtensions() throws Exception {
        File directory = new File(temporaryRoot, "lazy");
        try (Cache cache = Clorine.create(directory)) {
            cache.put("known", new User("disk", 4));
            cache.flushAsync().get();
        }
        Files.write(new File(directory, "entries/ignored.bin").toPath(), new byte[]{1, 2, 3});
        try (Cache reopened = Clorine.create(directory)) {
            assertEquals("disk", reopened.get("known", User.class).name);
        }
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

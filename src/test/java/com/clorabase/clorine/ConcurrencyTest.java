package com.clorabase.clorine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.clorabase.clorine.codecs.ModelFactory;
import com.clorabase.clorine.codecs.PayloadCodec;
import com.clorabase.clorine.codecs.StandaloneCodec;
import com.clorabase.clorine.codecs.Utf8Codec;
import com.clorabase.clorine.internals.DiskCoordinator;
import com.clorabase.clorine.internals.EntryFileIO;
import com.clorabase.clorine.internals.FileStore;
import com.clorabase.clorine.internals.StandaloneFile;

import static org.junit.jupiter.api.Assertions.*;

class ConcurrencyTest {
    @TempDir
    File temporaryRoot;



    @Test
    void externalDiskFastAccountingDeclinesUpdatesThatNeedEviction() throws Exception {
        FileStore store = new FileStore(new File(temporaryRoot, "external-disk-fast-accounting"));
        store.initializeDiskUsage(100L, 60L);
        assertEquals(60L, store.tryUpdateExternalDiskBytesWithoutEviction(80L, 100L));
        assertEquals(FileStore.EXTERNAL_UPDATE_REQUIRES_EVICTION,
                store.tryUpdateExternalDiskBytesWithoutEviction(101L, 100L));
        // A declined update must leave the reservation at 80, not partially apply 101.
        assertEquals(80L, store.tryUpdateExternalDiskBytesWithoutEviction(90L, 100L));
    }

    @Test
    void standaloneGrowthStillEvictsPojoEntriesWhenSharedDiskBudgetIsExceeded() throws Exception {
        File directory = new File(temporaryRoot, "standalone-growth-eviction-fallback");
        Cache cache = Clorine.create(directory, new CacheConfig(512, 128, 4096));
        String body = "p".repeat(20 * 1024);
        String standalone = "s".repeat(60 * 1024);
        try {
            for (int i = 0; i < 6; i++) {
                cache.put("pojo-" + i, new LargeValue(body));
            }
            cache.flushAsync().get(30, TimeUnit.SECONDS);
            cache.put("standalone", standalone);
            cache.flushAsync().get(30, TimeUnit.SECONDS);
            assertEquals(standalone, cache.get("standalone", String.class));
            cache.close();

            Cache reopened = Clorine.create(directory, new CacheConfig(512, 128, 4096));
            try {
                assertEquals(standalone, reopened.get("standalone", String.class));
            } finally {
                reopened.close();
            }
        } finally {
            try {
                cache.close();
            } catch (RuntimeException ignored) {
                // The cache may already have been closed before reopening.
            }
        }
    }

    @Test
    void nonEvictingStandaloneWritesDoNotAcquireGlobalDiskWriteBarrier() throws Exception {
        // A small full snapshot and a large in-place patch must both progress while another
        // thread owns the global write barrier. Only an external-size increase that requires
        // POJO eviction is allowed to acquire that barrier.
        File smallDirectory = new File(temporaryRoot, "standalone-small-fast-accounting");
        Cache smallCache = Clorine.create(smallDirectory, new CacheConfig(1024, 8192, 4096));
        try {
            smallCache.put("existing", "before");
            smallCache.flushAsync().get(5, TimeUnit.SECONDS);
            java.util.concurrent.locks.Lock barrier = globalDiskWriteBarrier(smallCache);
            barrier.lock();
            try {
                // Same-size replacement and a growing full snapshot both fit the disk budget.
                smallCache.put("existing", "after");
                smallCache.put("growing-entry", "a-larger-value-that-still-fits");
                smallCache.flushAsync().get(5, TimeUnit.SECONDS);
                assertEquals("after", smallCache.get("existing", String.class));
                assertEquals("a-larger-value-that-still-fits", smallCache.get("growing-entry", String.class));

                // Removing the final standalone key takes the standalone-clear task path.
                smallCache.remove("existing");
                smallCache.flushAsync().get(5, TimeUnit.SECONDS);
                smallCache.remove("growing-entry");
                smallCache.flushAsync().get(5, TimeUnit.SECONDS);
            } finally {
                barrier.unlock();
            }
            assertNull(smallCache.get("existing", String.class));
            assertNull(smallCache.get("growing-entry", String.class));
        } finally {
            smallCache.close();
        }

        File patchDirectory = new File(temporaryRoot, "standalone-patch-fast-accounting");
        Cache patchCache = Clorine.create(patchDirectory, new CacheConfig(4096, 8192, 4096));
        try {
            char[] chars = new char[1024];
            java.util.Arrays.fill(chars, 'a');
            String first = new String(chars);
            java.util.Arrays.fill(chars, 'b');
            String second = new String(chars);
            for (int i = 0; i < 1100; i++) {
                patchCache.put("patch-key-" + i, first);
            }
            patchCache.flushAsync().get(30, TimeUnit.SECONDS);

            java.util.concurrent.locks.Lock barrier = globalDiskWriteBarrier(patchCache);
            barrier.lock();
            try {
                patchCache.put("patch-key-0", second);
                patchCache.flushAsync().get(5, TimeUnit.SECONDS);
            } finally {
                barrier.unlock();
            }
            assertEquals(second, patchCache.get("patch-key-0", String.class));
        } finally {
            patchCache.close();
        }
    }

    private static java.util.concurrent.locks.Lock globalDiskWriteBarrier(Cache cache) throws Exception {
        java.lang.reflect.Field coordinatorField = ClorineCache.class.getDeclaredField("diskCoordinator");
        coordinatorField.setAccessible(true);
        Object coordinator = coordinatorField.get(cache);
        java.lang.reflect.Field lockField = DiskCoordinator.class.getDeclaredField("diskIoLock");
        lockField.setAccessible(true);
        java.util.concurrent.locks.ReentrantReadWriteLock lock =
                (java.util.concurrent.locks.ReentrantReadWriteLock) lockField.get(coordinator);
        return lock.writeLock();
    }

    @Test
    void concurrentMutationsAndReadsRemainUsable() throws Exception {
        final Cache cache = Clorine.create(new File(temporaryRoot, "concurrent"),
                new CacheConfig(1024, 8192, 4096));
        final int workers = 8;
        final CountDownLatch ready = new CountDownLatch(workers);
        final CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        try {
            List<Future<Void>> tasks = new ArrayList<Future<Void>>();
            for (int worker = 0; worker < workers; worker++) {
                final int workerId = worker;
                tasks.add(pool.submit(new Callable<Void>() {
                    @Override
                    public Void call() throws Exception {
                        ready.countDown();
                        start.await();
                        for (int i = 0; i < 150; i++) {
                            String key = "k-" + ((i + workerId) % 24);
                            cache.put(key, new Value(workerId * 1000 + i));
                            cache.get(key, Value.class);
                            if (i % 17 == 0) {
                                cache.remove(key);
                            }
                            if (i % 53 == 0) {
                                cache.clear();
                            }
                        }
                        return null;
                    }
                }));
            }

            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            for (Future<Void> task : tasks) {
                task.get(30, TimeUnit.SECONDS);
            }
            cache.flushAsync().get(30, TimeUnit.SECONDS);
        } finally {
            // Release workers even when setup or a worker fails, then stop the pool
            // before closing the cache they are using.
            start.countDown();
            pool.shutdownNow();
            try {
                assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            } finally {
                cache.close();
            }
        }
    }


    @Test
    void concurrentHotKeyWritesPersistTheFinalAcceptedVersion() throws Exception {
        File directory = new File(temporaryRoot, "concurrent-hot-key-writes");
        final Cache cache = Clorine.create(directory,
                new CacheConfig(1024, 8192, 4096));
        final int workers = 4;
        final int writesPerWorker = 250;
        final CountDownLatch ready = new CountDownLatch(workers);
        final CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        try {
            List<Future<Void>> writes = new ArrayList<Future<Void>>();
            for (int worker = 0; worker < workers; worker++) {
                final int workerId = worker;
                writes.add(pool.submit(new Callable<Void>() {
                    @Override
                    public Void call() throws Exception {
                        ready.countDown();
                        start.await();
                        for (int i = 0; i < writesPerWorker; i++) {
                            cache.put("hot", new Value(workerId * writesPerWorker + i));
                        }
                        return null;
                    }
                }));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            for (Future<Void> write : writes) {
                write.get(30, TimeUnit.SECONDS);
            }
            cache.flushAsync().get(30, TimeUnit.SECONDS);
            int expectedValue = cache.get("hot", Value.class).value;
            cache.close();

            Cache reopened = Clorine.create(directory,
                    new CacheConfig(1024, 8192, 4096));
            try {
                assertEquals(expectedValue, reopened.get("hot", Value.class).value);
            } finally {
                reopened.close();
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            cache.close();
        }
    }

    @Test
    void diskOnlyPojoAndStandalonePutsForSameKeyAreMutuallyExclusive() throws Exception {
        File directory = new File(temporaryRoot, "disk-only-pojo-standalone-key-race");
        Cache cache = Clorine.create(directory, new CacheConfig(1, 1024, 4096));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        String standaloneValue = "s".repeat(512);
        String pojoValue = "p".repeat(4096);
        try {
            for (int round = 0; round < 32; round++) {
                cache.remove("shared-key");
                cache.flushAsync().get(10, TimeUnit.SECONDS);

                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch start = new CountDownLatch(1);
                AtomicReference<String> winner = new AtomicReference<String>();
                AtomicInteger accepted = new AtomicInteger();
                Future<?> pojo = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    try {
                        cache.put("shared-key", new LargeValue(pojoValue));
                        accepted.incrementAndGet();
                        winner.compareAndSet(null, "pojo");
                    } catch (CacheException expectedConflict) {
                        // The standalone mutation won the per-key publication race.
                    }
                    return null;
                });
                Future<?> standalone = pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    try {
                        cache.put("shared-key", standaloneValue);
                        accepted.incrementAndGet();
                        winner.compareAndSet(null, "standalone");
                    } catch (CacheException expectedConflict) {
                        // The disk-only POJO mutation won the per-key publication race.
                    }
                    return null;
                });

                assertTrue(ready.await(5, TimeUnit.SECONDS));
                start.countDown();
                pojo.get(10, TimeUnit.SECONDS);
                standalone.get(10, TimeUnit.SECONDS);
                assertEquals(1, accepted.get(), "exactly one value type must win the same-key race");
                assertNotNull(winner.get());
                cache.flushAsync().get(10, TimeUnit.SECONDS);
                if ("pojo".equals(winner.get())) {
                    assertEquals(pojoValue, cache.get("shared-key", LargeValue.class).body);
                } else {
                    assertEquals(standaloneValue, cache.get("shared-key", String.class));
                }
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            cache.close();
        }
    }


    @Test
    void concurrentStandaloneMutationsRemainConsistentAcrossOverlappingSnapshotEpochs() throws Exception {
        File directory = new File(temporaryRoot, "concurrent-standalone-undo-snapshot-epochs");
        final Cache cache = Clorine.create(directory, new CacheConfig(16384, 32768, 8192));
        final int workers = 4;
        final int keysPerWorker = 64;
        final int epochs = 5;
        final CyclicBarrier epochReady = new CyclicBarrier(workers + 1);
        final CyclicBarrier epochReleased = new CyclicBarrier(workers + 1);
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        try {
            for (int i = 0; i < 2048; i++) {
                cache.put("snapshot-base-" + i, "base-value-" + i + "-" + "b".repeat(256));
            }
            cache.flushAsync().get(30, TimeUnit.SECONDS);

            List<Future<Void>> writers = new ArrayList<Future<Void>>();
            for (int worker = 0; worker < workers; worker++) {
                final int workerId = worker;
                writers.add(pool.submit(() -> {
                    for (int epoch = 0; epoch < epochs; epoch++) {
                        for (int i = 0; i < keysPerWorker; i++) {
                            String key = "concurrent-" + workerId + "-" + i;
                            cache.put(key, "epoch-" + epoch + "-" + workerId + "-" + i);
                            if (i % 13 == 0) {
                                cache.remove(key);
                                if ((epoch & 1) == 0) {
                                    cache.put(key, "restored-" + epoch + "-" + workerId + "-" + i);
                                }
                            }
                        }
                        epochReady.await(30, TimeUnit.SECONDS);
                        epochReleased.await(30, TimeUnit.SECONDS);
                    }
                    cache.remove("concurrent-" + workerId + "-1");
                    return null;
                }));
            }

            List<Future<Void>> flushes = new ArrayList<Future<Void>>();
            for (int epoch = 0; epoch < epochs; epoch++) {
                epochReady.await(30, TimeUnit.SECONDS);
                // Each flush pins an exact standalone namespace boundary. Writers resume only
                // after the boundary has been accepted, then mutate while its snapshot may still
                // be serializing on the standalone worker.
                flushes.add(cache.flushAsync());
                epochReleased.await(30, TimeUnit.SECONDS);
            }
            for (Future<Void> writer : writers) {
                writer.get(30, TimeUnit.SECONDS);
            }
            for (Future<Void> flush : flushes) {
                flush.get(30, TimeUnit.SECONDS);
            }
            cache.flushAsync().get(30, TimeUnit.SECONDS);

            for (int worker = 0; worker < workers; worker++) {
                for (int i = 0; i < keysPerWorker; i++) {
                    String key = "concurrent-" + worker + "-" + i;
                    if (i == 1) {
                        assertNull(cache.get(key, Object.class));
                    } else if (i % 13 == 0) {
                        assertEquals("restored-4-" + worker + "-" + i,
                                cache.get(key, String.class));
                    } else {
                        assertEquals("epoch-4-" + worker + "-" + i,
                                cache.get(key, String.class));
                    }
                }
            }
            cache.close();

            Cache reopened = Clorine.create(directory, new CacheConfig(16384, 32768, 8192));
            try {
                for (int i = 0; i < 2048; i++) {
                    assertEquals("base-value-" + i + "-" + "b".repeat(256),
                            reopened.get("snapshot-base-" + i, String.class));
                }
                for (int worker = 0; worker < workers; worker++) {
                    for (int i = 0; i < keysPerWorker; i++) {
                        String key = "concurrent-" + worker + "-" + i;
                        if (i == 1) {
                            assertNull(reopened.get(key, Object.class));
                        } else if (i % 13 == 0) {
                            assertEquals("restored-4-" + worker + "-" + i,
                                    reopened.get(key, String.class));
                        } else {
                            assertEquals("epoch-4-" + worker + "-" + i,
                                    reopened.get(key, String.class));
                        }
                    }
                }
            } finally {
                reopened.close();
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            try {
                cache.close();
            } catch (RuntimeException ignored) {
                // The cache may already have been closed before reopening.
            }
        }
    }

    @Test
    void concurrentStandaloneSnapshotWritersPersistEveryAcceptedKey() throws Exception {
        File directory = new File(temporaryRoot, "concurrent-standalone-snapshots");
        final Cache cache = Clorine.create(directory, new CacheConfig(8192, 16384, 4096));
        final int workers = 4;
        final int writesPerWorker = 40;
        final CountDownLatch ready = new CountDownLatch(workers);
        final CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        try {
            List<Future<Void>> writes = new ArrayList<Future<Void>>();
            for (int worker = 0; worker < workers; worker++) {
                final int workerId = worker;
                writes.add(pool.submit(new Callable<Void>() {
                    @Override
                    public Void call() throws Exception {
                        ready.countDown();
                        start.await();
                        for (int i = 0; i < writesPerWorker; i++) {
                            cache.put("standalone-" + workerId + "-" + i,
                                    "value-" + workerId + "-" + i);
                        }
                        return null;
                    }
                }));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            for (Future<Void> write : writes) {
                write.get(30, TimeUnit.SECONDS);
            }
            cache.flushAsync().get(30, TimeUnit.SECONDS);
            for (int worker = 0; worker < workers; worker++) {
                for (int i = 0; i < writesPerWorker; i++) {
                    assertEquals("value-" + worker + "-" + i,
                            cache.get("standalone-" + worker + "-" + i, String.class));
                }
            }
            cache.close();

            Cache reopened = Clorine.create(directory, new CacheConfig(8192, 16384, 4096));
            try {
                for (int worker = 0; worker < workers; worker++) {
                    for (int i = 0; i < writesPerWorker; i++) {
                        assertEquals("value-" + worker + "-" + i,
                                reopened.get("standalone-" + worker + "-" + i, String.class));
                    }
                }
            } finally {
                reopened.close();
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            cache.close();
        }
    }

    @Test
    void memoryHitsDoNotAcquireTheGlobalCacheStateLock() throws Exception {
        final Cache cache = Clorine.createMemoryOnly();
        cache.put("hot", new Value(42));
        java.lang.reflect.Field lockField = ClorineCache.class.getDeclaredField("lock");
        lockField.setAccessible(true);
        final Object stateLock = lockField.get(cache);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            synchronized (stateLock) {
                Future<Value> result = pool.submit(new Callable<Value>() {
                    @Override
                    public Value call() {
                        return cache.get("hot", Value.class);
                    }
                });
                // The caller deliberately holds ClorineCache.lock. A successful L1 read proves
                // the hit path uses concurrent lookup rather than the global state monitor.
                assertEquals(42, result.get(2, TimeUnit.SECONDS).value);
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            cache.close();
        }
    }

    @Test
    void diskWriteLockWaiterPreventsNewDirectReadersFromBarging() throws Exception {
        FileStore fileStore = new FileStore(new File(temporaryRoot, "writer-waiting"));
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 1024L, 16,
                (file, embeddedKey) -> { });
        ExecutorService pool = Executors.newSingleThreadExecutor();
        boolean readLockHeld = false;
        try {
            assertTrue(coordinator.tryAcquireReadLock());
            readLockHeld = true;
            Future<?> barrier = pool.submit(coordinator::awaitActiveReaders);

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
            boolean writerBlockedNewReaders = false;
            while (System.nanoTime() < deadline) {
                if (!coordinator.tryAcquireReadLock()) {
                    writerBlockedNewReaders = true;
                    break;
                }
                coordinator.releaseReadLock();
                Thread.yield();
            }
            assertTrue(writerBlockedNewReaders,
                    "A queued write-lock barrier must stop new direct readers from barging");

            coordinator.releaseReadLock();
            readLockHeld = false;
            barrier.get(5, TimeUnit.SECONDS);
            assertTrue(coordinator.tryAcquireReadLock());
            coordinator.releaseReadLock();
        } finally {
            if (readLockHeld) {
                coordinator.releaseReadLock();
            }
            coordinator.shutdown();
            coordinator.awaitTermination();
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void standalonePersistenceUsesItsOwnWorkerAndFlushWaitsForBothWorkers() throws Exception {
        File directory = new File(temporaryRoot, "dedicated-standalone-worker");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        StandaloneFile standaloneFile = new StandaloneFile(directory, new File(directory, "temporary"));
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 32,
                (file, embeddedKey) -> { });
        AtomicReference<String> diskWorker = new AtomicReference<>();
        AtomicReference<String> standaloneWorker = new AtomicReference<>();
        CountDownLatch standaloneCallbackEntered = new CountDownLatch(1);
        CountDownLatch releaseStandaloneCallback = new CountDownLatch(1);
        Map<String, Object> values = Map.of("worker", "standalone");
        try {
            coordinator.executeRead(() -> diskWorker.set(Thread.currentThread().getName()));
            coordinator.enqueueStandaloneWrite(standaloneFile, values,
                    StandaloneCodec.measureEncodedMapSize(values), ranges -> {
                        standaloneWorker.set(Thread.currentThread().getName());
                        standaloneCallbackEntered.countDown();
                        try {
                            releaseStandaloneCallback.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(e);
                        }
                    });

            Future<Void> flush = coordinator.flushAsync();
            assertTrue(standaloneCallbackEntered.await(5, TimeUnit.SECONDS));
            assertFalse(flush.isDone(), "flush must wait for the standalone worker barrier");
            releaseStandaloneCallback.countDown();
            flush.get(5, TimeUnit.SECONDS);

            assertEquals("clorine-disk-worker-0", diskWorker.get());
            assertEquals("clorine-standalone-worker", standaloneWorker.get());
            assertEquals(values, standaloneFile.read());
        } finally {
            releaseStandaloneCallback.countDown();
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void pojoWorkerStripesPreserveSameKeyOrderAndAllowDifferentKeysToRunInParallel() throws Exception {
        File directory = new File(temporaryRoot, "pojo-key-stripes");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 64,
                (file, embeddedKey) -> { });
        try {
            java.lang.reflect.Field workersField = DiskCoordinator.class.getDeclaredField("diskWorkers");
            workersField.setAccessible(true);
            int workerCount = java.lang.reflect.Array.getLength(workersField.get(coordinator));
            java.lang.reflect.Method workerForKey = DiskCoordinator.class.getDeclaredMethod("workerForKey", String.class);
            workerForKey.setAccessible(true);

            String firstKey = "stripe-key-0";
            String secondKey = null;
            Object firstWorker = workerForKey.invoke(coordinator, firstKey);
            for (int i = 1; i < 1000; i++) {
                String candidate = "stripe-key-" + i;
                if (workerForKey.invoke(coordinator, candidate) != firstWorker) {
                    secondKey = candidate;
                    break;
                }
            }

            // A single-CPU environment intentionally configures one stripe. Same-key FIFO is
            // still tested there; cross-stripe overlap is exercised whenever multiple stripes exist.
            CountDownLatch firstSameKeyStarted = new CountDownLatch(1);
            CountDownLatch releaseSameKey = new CountDownLatch(1);
            CountDownLatch secondSameKeyStarted = new CountDownLatch(1);
            CountDownLatch releaseStripes = new CountDownLatch(1);
            try {
                coordinator.executeRead(firstKey, () -> {
                    firstSameKeyStarted.countDown();
                    try {
                        releaseSameKey.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertTrue(firstSameKeyStarted.await(5, TimeUnit.SECONDS));
                coordinator.executeRead(firstKey, secondSameKeyStarted::countDown);
                assertFalse(secondSameKeyStarted.await(150, TimeUnit.MILLISECONDS),
                        "A second task for the same key must remain behind its first task");
                releaseSameKey.countDown();
                assertTrue(secondSameKeyStarted.await(5, TimeUnit.SECONDS));

                if (workerCount > 1) {
                    assertNotNull(secondKey, "A second key must map to a different worker stripe");
                    CountDownLatch bothStripesStarted = new CountDownLatch(2);
                    AtomicReference<String> firstThread = new AtomicReference<>();
                    AtomicReference<String> secondThread = new AtomicReference<>();
                    coordinator.executeRead(firstKey, () -> {
                        firstThread.set(Thread.currentThread().getName());
                        bothStripesStarted.countDown();
                        try {
                            releaseStripes.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });
                    coordinator.executeRead(secondKey, () -> {
                        secondThread.set(Thread.currentThread().getName());
                        bothStripesStarted.countDown();
                        try {
                            releaseStripes.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });
                    assertTrue(bothStripesStarted.await(5, TimeUnit.SECONDS),
                            "Independent key stripes should be able to run concurrently");
                    assertFalse(firstThread.get().equals(secondThread.get()));
                }
                releaseStripes.countDown();
                coordinator.flushAsync().get(5, TimeUnit.SECONDS);
            } finally {
                releaseSameKey.countDown();
                releaseStripes.countDown();
            }
        } finally {
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void independentEntryCommitsDoNotHoldTheSharedAccountingMonitor() throws Exception {
        File directory = new File(temporaryRoot, "parallel-entry-commits");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(16_384L, 0L);
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 16_384L, 32,
                (file, embeddedKey) -> { });

        String firstKey = "parallel-commit-0";
        File firstFile = fileStore.fileForKey(firstKey);
        int firstPathStripe = firstFile.getName().hashCode() & 63;
        java.lang.reflect.Method workerForKey = DiskCoordinator.class.getDeclaredMethod(
                "workerForKey", String.class);
        workerForKey.setAccessible(true);
        java.lang.reflect.Field workersField = DiskCoordinator.class.getDeclaredField("diskWorkers");
        workersField.setAccessible(true);
        if (java.lang.reflect.Array.getLength(workersField.get(coordinator)) < 2) {
            coordinator.shutdown();
            coordinator.awaitTermination();
            return;
        }
        Object firstWorker = workerForKey.invoke(coordinator, firstKey);
        String secondKey = null;
        File secondFile = null;
        for (int i = 1; i < 10_000; i++) {
            String candidate = "parallel-commit-" + i;
            File candidateFile = fileStore.fileForKey(candidate);
            if (workerForKey.invoke(coordinator, candidate) != firstWorker
                    && (candidateFile.getName().hashCode() & 63) != firstPathStripe) {
                secondKey = candidate;
                secondFile = candidateFile;
                break;
            }
        }
        assertNotNull(secondKey, "Could not find a key on a different worker and path stripe");
        assertNotNull(secondFile);

        java.lang.reflect.Field accountingField = FileStore.class.getDeclaredField("accountingLock");
        accountingField.setAccessible(true);
        Object accountingLock = accountingField.get(fileStore);
        AtomicReference<DiskCoordinator.MutationResult> firstResult = new AtomicReference<>();
        AtomicReference<DiskCoordinator.MutationResult> secondResult = new AtomicReference<>();
        try {
            synchronized (accountingLock) {
                coordinator.enqueueWrite(firstKey, new DiskCoordinator.EntryState(), firstFile,
                        Utf8Codec.encodeCacheKey(firstKey), PayloadCodec.encodeOwned(
                                new Value(101), ModelFactory.metadata(Value.class)), firstResult::set);
                coordinator.enqueueWrite(secondKey, new DiskCoordinator.EntryState(), secondFile,
                        Utf8Codec.encodeCacheKey(secondKey), PayloadCodec.encodeOwned(
                                new Value(202), ModelFactory.metadata(Value.class)), secondResult::set);

                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
                while (System.nanoTime() < deadline
                        && (!fileStore.entryExists(firstFile) || !fileStore.entryExists(secondFile))) {
                    Thread.yield();
                }
                assertTrue(fileStore.entryExists(firstFile),
                        "The first atomic replacement should complete before accounting is released");
                assertTrue(fileStore.entryExists(secondFile),
                        "An independent atomic replacement must not wait for the accounting monitor");
                assertNull(firstResult.get(), "Completion must wait until exact accounting is applied");
                assertNull(secondResult.get(), "Completion must wait until exact accounting is applied");
            }

            coordinator.flushAsync().get(5, TimeUnit.SECONDS);
            assertNotNull(firstResult.get());
            assertNotNull(secondResult.get());
            assertTrue(firstResult.get().succeeded());
            assertTrue(secondResult.get().succeeded());
        } finally {
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void samePathAtomicReplacementCanCommitDuringRead() throws Exception {
        File directory = new File(temporaryRoot, "same-path-atomic-replacement");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 32,
                (file, embeddedKey) -> { });

        String key = "held-entry-read-0";
        File entryFile = fileStore.fileForKey(key);

        boolean readLockHeld = false;
        try {
            assertTrue(coordinator.tryAcquireReadLock(entryFile));
            readLockHeld = true;

            Value value = new Value(73);
            PayloadCodec.EncodedPayload payload = PayloadCodec.encodeOwned(
                    value, ModelFactory.metadata(Value.class));
            AtomicReference<DiskCoordinator.MutationResult> completed = new AtomicReference<>();
            coordinator.enqueueWrite(key, new DiskCoordinator.EntryState(), entryFile,
                    Utf8Codec.encodeCacheKey(key), payload, completed::set);

            // Atomic replacement must not wait for the same path's ordinary read barrier.
            coordinator.flushAsync().get(5, TimeUnit.SECONDS);
            assertTrue(fileStore.entryExists(entryFile),
                    "Atomic replacement should commit while an ordinary read is in flight");
            assertNotNull(completed.get());
            assertTrue(completed.get().succeeded());
            assertNotNull(fileStore.readPayloadBuffer(entryFile, key),
                    "The replacement remains readable while the ordinary read barrier is held");
        } finally {
            if (readLockHeld) {
                coordinator.releaseReadLock(entryFile);
            }
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void deleteWaitsForInflightDirectRead() throws Exception {
        File directory = new File(temporaryRoot, "delete-read-barrier");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        String key = "delete-read-key";
        byte[] keyBytes = Utf8Codec.encodeCacheKey(key);
        PayloadCodec.EncodedPayload encoded = PayloadCodec.encodeOwned(new Value(91),
                ModelFactory.metadata(Value.class));
        File entryFile = fileStore.fileForKey(key);
        fileStore.write(entryFile, keyBytes, encoded.data(), encoded.length,
                8192L, -1L, null);

        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 32,
                (file, embeddedKey) -> { });
        boolean readLockHeld = false;
        try {
            assertTrue(coordinator.tryAcquireReadLock(entryFile));
            readLockHeld = true;
            coordinator.enqueueDelete(key, "delete test entry", entryFile,
                    new DiskCoordinator.EntryState(), result -> { });
            Future<Void> flushed = coordinator.flushAsync();

            try {
                flushed.get(100, TimeUnit.MILLISECONDS);
                assertTrue(false, "Delete must wait while a direct read holds the global read barrier");
            } catch (java.util.concurrent.TimeoutException expected) {
                assertTrue(fileStore.entryExists(entryFile));
            }

            coordinator.releaseReadLock(entryFile);
            readLockHeld = false;
            flushed.get(5, TimeUnit.SECONDS);
            assertFalse(fileStore.entryExists(entryFile));
        } finally {
            if (readLockHeld) {
                coordinator.releaseReadLock(entryFile);
            }
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void trackedDeleteDoesNotBlockUnrelatedReadWhenTargetHasNoReaders() throws Exception {
        File directory = new File(temporaryRoot, "tracked-delete-entry-lock");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        String key = "tracked-delete-target";
        File targetFile = fileStore.fileForKey(key);
        File unrelatedFile = fileStore.fileForKey("unrelated-reader");
        byte[] keyBytes = Utf8Codec.encodeCacheKey(key);
        byte[] unrelatedKeyBytes = Utf8Codec.encodeCacheKey("unrelated-reader");
        PayloadCodec.EncodedPayload encoded = PayloadCodec.encodeOwned(new Value(13),
                ModelFactory.metadata(Value.class));
        fileStore.write(targetFile, keyBytes, encoded.data(), encoded.length, 8192L, -1L, null);
        fileStore.write(unrelatedFile, unrelatedKeyBytes, encoded.data(), encoded.length, 8192L, -1L, null);

        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 32,
                (file, embeddedKey) -> { });
        boolean unrelatedReadHeld = false;
        try {
            assertTrue(coordinator.tryAcquireReadLock(unrelatedFile));
            unrelatedReadHeld = true;
            coordinator.enqueueDelete(key, "tracked delete test", targetFile,
                    new DiskCoordinator.EntryState(), true, result -> { });

            Future<Void> flushed = coordinator.flushAsync();
            flushed.get(5, TimeUnit.SECONDS);
            assertFalse(fileStore.entryExists(targetFile),
                    "Tracked delete should remove its target while an unrelated read remains active");
            assertTrue(fileStore.entryExists(unrelatedFile),
                    "The unrelated reader's file must remain present");
        } finally {
            if (unrelatedReadHeld) {
                coordinator.releaseReadLock(unrelatedFile);
            }
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void trackedDeleteFallsBackToGlobalBarrierWhenTargetHasInflightReaders() throws Exception {
        File directory = new File(temporaryRoot, "tracked-delete-global-fallback");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        String key = "tracked-delete-fallback-target";
        File targetFile = fileStore.fileForKey(key);
        File unrelatedFile = fileStore.fileForKey("fallback-unrelated-reader");
        byte[] keyBytes = Utf8Codec.encodeCacheKey(key);
        byte[] unrelatedKeyBytes = Utf8Codec.encodeCacheKey("fallback-unrelated-reader");
        PayloadCodec.EncodedPayload encoded = PayloadCodec.encodeOwned(new Value(17),
                ModelFactory.metadata(Value.class));
        fileStore.write(targetFile, keyBytes, encoded.data(), encoded.length, 8192L, -1L, null);
        fileStore.write(unrelatedFile, unrelatedKeyBytes, encoded.data(), encoded.length, 8192L, -1L, null);

        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 32,
                (file, embeddedKey) -> { });
        boolean unrelatedReadHeld = false;
        try {
            assertTrue(coordinator.tryAcquireReadLock(unrelatedFile));
            unrelatedReadHeld = true;
            DiskCoordinator.EntryState targetState = new DiskCoordinator.EntryState();
            targetState.incrementInFlightReads();
            coordinator.enqueueDelete(key, "tracked delete fallback test", targetFile,
                    targetState, true, result -> { });

            Future<Void> flushed = coordinator.flushAsync();
            try {
                flushed.get(100, TimeUnit.MILLISECONDS);
                assertTrue(false, "A delete with an in-flight target reader must use the global barrier");
            } catch (java.util.concurrent.TimeoutException expected) {
                assertTrue(fileStore.entryExists(targetFile));
            }

            coordinator.releaseReadLock(unrelatedFile);
            unrelatedReadHeld = false;
            flushed.get(5, TimeUnit.SECONDS);
            assertFalse(fileStore.entryExists(targetFile));
        } finally {
            if (unrelatedReadHeld) {
                coordinator.releaseReadLock(unrelatedFile);
            }
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void staleInvalidCleanupCannotDeleteNewValidReplacement() throws Exception {
        File directory = new File(temporaryRoot, "stale-invalid-cleanup");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        String key = "replace-during-invalid-cleanup";
        byte[] keyBytes = Utf8Codec.encodeCacheKey(key);
        File entryFile = fileStore.fileForKey(key);
        byte[] malformedPayload = new byte[] {0x01, 0x02, 0x03};
        PayloadCodec.EncodedPayload secondPayload = PayloadCodec.encodeOwned(new Value(2),
                ModelFactory.metadata(Value.class));
        fileStore.write(entryFile, keyBytes, malformedPayload, malformedPayload.length,
                8192L, -1L, null);
        EntryFileIO.PayloadBuffer stalePayload = fileStore.readPayloadBuffer(entryFile, key);
        fileStore.write(entryFile, keyBytes, secondPayload.data(), secondPayload.length,
                8192L, -1L, null);

        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 32,
                (file, embeddedKey) -> { });
        try {
            coordinator.discardInvalidEntry(entryFile, key, stalePayload);
            coordinator.discardInvalidEntry(entryFile, key, null);

            EntryFileIO.PayloadBuffer current = fileStore.readPayloadBuffer(entryFile, key);
            assertNotNull(current, "A stale invalid read must not delete the valid replacement");
            Value decoded = new Value();
            PayloadCodec.decodeInto(current.data, current.offset, current.length, decoded,
                    ModelFactory.metadata(Value.class));
            assertEquals(2, decoded.value);
        } finally {
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void pendingOperationLimitIsSharedAcrossDiskWorkers() throws Exception {
        File directory = new File(temporaryRoot, "shared-pending-limit");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        StandaloneFile standaloneFile = new StandaloneFile(directory, new File(directory, "temporary"));
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 1,
                (file, embeddedKey) -> { });
        CountDownLatch workerStarted = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        CountDownLatch queuedTaskFinished = new CountDownLatch(1);
        CountDownLatch standaloneWriteFinished = new CountDownLatch(1);
        Map<String, Object> values = Map.of("pending", "limit");
        try {
            coordinator.executeRead(() -> {
                workerStarted.countDown();
                try {
                    releaseWorker.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(workerStarted.await(5, TimeUnit.SECONDS));
            coordinator.executeRead(queuedTaskFinished::countDown);

            assertThrows(CacheException.class, () -> coordinator.enqueueStandaloneWrite(
                    standaloneFile, values, StandaloneCodec.measureEncodedMapSize(values), null));

            releaseWorker.countDown();
            assertTrue(queuedTaskFinished.await(5, TimeUnit.SECONDS));
            coordinator.enqueueStandaloneWrite(standaloneFile, values,
                    StandaloneCodec.measureEncodedMapSize(values), ranges -> standaloneWriteFinished.countDown());
            assertTrue(standaloneWriteFinished.await(5, TimeUnit.SECONDS));
            coordinator.flushAsync().get(5, TimeUnit.SECONDS);
            assertEquals(values, standaloneFile.read());
        } finally {
            releaseWorker.countDown();
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void singlePartDiskTasksRestoreSharedQueuePermits() throws Exception {
        File directory = new File(temporaryRoot, "single-part-queue-permits");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        StandaloneFile standaloneFile = new StandaloneFile(directory, new File(directory, "temporary"));
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 8,
                (file, embeddedKey) -> { });
        java.lang.reflect.Field permitsField = DiskCoordinator.class
                .getDeclaredField("pendingOperationPermits");
        permitsField.setAccessible(true);
        Semaphore permits = (Semaphore) permitsField.get(coordinator);
        int initialPermits = permits.availablePermits();
        String key = "single-part-permit-key";
        File entryFile = fileStore.fileForKey(key);
        try {
            CountDownLatch readFinished = new CountDownLatch(1);
            coordinator.executeRead(key, readFinished::countDown);
            coordinator.flushAsync().get(5, TimeUnit.SECONDS);
            assertTrue(readFinished.await(5, TimeUnit.SECONDS));
            assertEquals(initialPermits, permits.availablePermits(),
                    "arbitrary read wrappers must release their permit when execution starts");

            AtomicReference<DiskCoordinator.MutationResult> writeResult = new AtomicReference<>();
            PayloadCodec.EncodedPayload payload = PayloadCodec.encodeOwned(new Value(17),
                    ModelFactory.metadata(Value.class));
            coordinator.enqueueWrite(key, new DiskCoordinator.EntryState(), entryFile,
                    Utf8Codec.encodeCacheKey(key), payload, writeResult::set);
            coordinator.flushAsync().get(5, TimeUnit.SECONDS);
            assertNotNull(writeResult.get());
            assertTrue(writeResult.get().succeeded());
            assertEquals(initialPermits, permits.availablePermits(),
                    "write tasks and the single-worker flush barrier must each release exactly one permit");

            coordinator.enqueueDelete(key, "delete single-part permit entry", entryFile,
                    new DiskCoordinator.EntryState(), result -> { });
            coordinator.flushAsync().get(5, TimeUnit.SECONDS);
            assertFalse(fileStore.entryExists(entryFile));
            assertEquals(initialPermits, permits.availablePermits(),
                    "delete tasks must release their permit when execution starts");

            Map<String, Object> values = Map.of("single-part", "standalone");
            coordinator.enqueueStandaloneWrite(standaloneFile, values,
                    StandaloneCodec.measureEncodedMapSize(values), null);
            coordinator.flushAsync().get(5, TimeUnit.SECONDS);
            assertEquals(values, standaloneFile.read());
            assertEquals(initialPermits, permits.availablePermits(),
                    "standalone tasks and their single-worker flush barrier must release permits");

            // Include both worker domains so flushAsync uses the multi-part QueueSlot path.
            coordinator.enqueueWrite(key, new DiskCoordinator.EntryState(), entryFile,
                    Utf8Codec.encodeCacheKey(key), PayloadCodec.encodeOwned(new Value(23),
                            ModelFactory.metadata(Value.class)), result -> { });
            coordinator.enqueueStandaloneWrite(standaloneFile, values,
                    StandaloneCodec.measureEncodedMapSize(values), null);
            coordinator.flushAsync().get(5, TimeUnit.SECONDS);
            assertEquals(initialPermits, permits.availablePermits(),
                    "multi-part barriers must retain their shared QueueSlot accounting");

            coordinator.shutdown();
            assertThrows(RejectedExecutionException.class,
                    () -> coordinator.executeRead(() -> { }));
            assertThrows(CacheException.class, () -> coordinator.enqueueStandaloneWrite(
                    standaloneFile, values, StandaloneCodec.measureEncodedMapSize(values), null));
            assertEquals(initialPermits, permits.availablePermits(),
                    "rejected single-part submissions must return their acquired permit");
        } finally {
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void supersededStandaloneSnapshotsReleaseQueueSlotAndPermit() throws Exception {
        File directory = new File(temporaryRoot, "standalone-superseded-queue-capacity");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        StandaloneFile standaloneFile = new StandaloneFile(directory, new File(directory, "temporary"));
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 2,
                (file, embeddedKey) -> { });
        CountDownLatch workerBlocked = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        CountDownLatch writeFinished = new CountDownLatch(1);
        Map<String, Object> stale = Map.of("snapshot", "stale");
        Map<String, Object> latest = Map.of("snapshot", "latest");
        try {
            java.lang.reflect.Field executorField = DiskCoordinator.class
                    .getDeclaredField("standaloneExecutor");
            executorField.setAccessible(true);
            java.util.concurrent.ThreadPoolExecutor standaloneExecutor =
                    (java.util.concurrent.ThreadPoolExecutor) executorField.get(coordinator);
            java.lang.reflect.Field permitsField = DiskCoordinator.class
                    .getDeclaredField("pendingOperationPermits");
            permitsField.setAccessible(true);
            Semaphore permits = (Semaphore) permitsField.get(coordinator);
            int initialPermits = permits.availablePermits();

            // Occupy the single standalone worker so accepted snapshots remain queued.
            standaloneExecutor.execute(() -> {
                workerBlocked.countDown();
                try {
                    releaseWorker.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(workerBlocked.await(5, TimeUnit.SECONDS));

            coordinator.enqueueStandaloneWrite(standaloneFile, stale,
                    StandaloneCodec.measureEncodedMapSize(stale), null);
            coordinator.enqueueStandaloneWrite(standaloneFile, latest,
                    StandaloneCodec.measureEncodedMapSize(latest), ranges -> writeFinished.countDown());

            // The coalesced snapshot no longer occupies a bounded queue slot or a shared permit.
            assertEquals(1, standaloneExecutor.getQueue().size(),
                    "A superseded queued snapshot must be removed from the executor queue");
            assertEquals(initialPermits - 1, permits.availablePermits(),
                    "A superseded queued snapshot must return its shared pending-operation permit");

            // With the superseded task still queued, this barrier at the configured limit
            // would be rejected as a false queue-full failure.
            Future<Void> flushed = coordinator.flushAsync();
            releaseWorker.countDown();
            flushed.get(5, TimeUnit.SECONDS);
            assertTrue(writeFinished.await(5, TimeUnit.SECONDS));
            assertEquals(latest, standaloneFile.read());
            assertEquals(initialPermits, permits.availablePermits());
        } finally {
            releaseWorker.countDown();
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void sameEpochQueuedSnapshotsAreFoldedIntoTheQueuedTaskInPlace() throws Exception {
        File directory = new File(temporaryRoot, "standalone-in-place-coalescing");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        StandaloneFile standaloneFile = new StandaloneFile(directory, new File(directory, "temporary"));
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 4,
                (file, embeddedKey) -> { });
        CountDownLatch workerBlocked = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        try {
            java.lang.reflect.Field executorField = DiskCoordinator.class
                    .getDeclaredField("standaloneExecutor");
            executorField.setAccessible(true);
            java.util.concurrent.ThreadPoolExecutor standaloneExecutor =
                    (java.util.concurrent.ThreadPoolExecutor) executorField.get(coordinator);
            java.lang.reflect.Field permitsField = DiskCoordinator.class
                    .getDeclaredField("pendingOperationPermits");
            permitsField.setAccessible(true);
            Semaphore permits = (Semaphore) permitsField.get(coordinator);
            java.lang.reflect.Field pendingField = DiskCoordinator.class
                    .getDeclaredField("pendingStandaloneWrite");
            pendingField.setAccessible(true);
            int initialPermits = permits.availablePermits();

            standaloneExecutor.execute(() -> {
                workerBlocked.countDown();
                try {
                    releaseWorker.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(workerBlocked.await(5, TimeUnit.SECONDS));

            Map<String, Object> stale = Map.of("snapshot", "stale");
            Map<String, Object> middle = Map.of("snapshot", "middle");
            Map<String, Object> latest = Map.of("snapshot", "latest-value");
            coordinator.enqueueStandaloneWrite(standaloneFile, stale,
                    StandaloneCodec.measureEncodedMapSize(stale), null);
            Object firstTask = pendingField.get(coordinator);
            int permitsAfterFirst = permits.availablePermits();

            coordinator.enqueueStandaloneWrite(standaloneFile, middle,
                    StandaloneCodec.measureEncodedMapSize(middle), null);
            coordinator.enqueueStandaloneWrite(standaloneFile, latest,
                    StandaloneCodec.measureEncodedMapSize(latest), ranges -> finished.countDown());

            assertSame(firstTask, pendingField.get(coordinator),
                    "same-epoch snapshots must fold into the queued task object in place");
            assertEquals(1, standaloneExecutor.getQueue().size(),
                    "in-place coalescing must not submit or remove executor tasks");
            assertEquals(permitsAfterFirst, permits.availablePermits(),
                    "in-place coalescing must not acquire additional pending-operation permits");

            releaseWorker.countDown();
            coordinator.flushAsync().get(5, TimeUnit.SECONDS);
            assertTrue(finished.await(5, TimeUnit.SECONDS));
            assertEquals(latest, standaloneFile.read());
            assertEquals(initialPermits, permits.availablePermits());
        } finally {
            releaseWorker.countDown();
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void coalescesQueuedPojoWritesInPlaceAndReleasesDisplacedPayloads() throws Exception {
        File directory = new File(temporaryRoot, "pojo-in-place-coalescing");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 1,
                (file, embeddedKey) -> { });
        String key = "in-place-hot-key";
        File entryFile = fileStore.fileForKey(key);
        DiskCoordinator.EntryState state = new DiskCoordinator.EntryState();
        CountDownLatch blockerStarted = new CountDownLatch(1);
        CountDownLatch releaseBlocker = new CountDownLatch(1);
        CountDownLatch latestCompleted = new CountDownLatch(1);
        AtomicInteger completionCalls = new AtomicInteger();
        try {
            coordinator.executeRead(key, () -> {
                blockerStarted.countDown();
                try {
                    if (!releaseBlocker.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Timed out waiting to release disk worker");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(blockerStarted.await(5, TimeUnit.SECONDS));

            PayloadCodec.EncodedPayload first = PayloadCodec.encodeOwned(
                    new Value(1), ModelFactory.metadata(Value.class));
            PayloadCodec.EncodedPayload middle = PayloadCodec.encodeOwned(
                    new Value(2), ModelFactory.metadata(Value.class));
            PayloadCodec.EncodedPayload latest = PayloadCodec.encodeOwned(
                    new Value(3), ModelFactory.metadata(Value.class));
            coordinator.enqueueWrite(key, state, entryFile, Utf8Codec.encodeCacheKey(key), first,
                    result -> completionCalls.addAndGet(100));
            coordinator.enqueueWrite(key, state, entryFile, Utf8Codec.encodeCacheKey(key), middle,
                    result -> completionCalls.addAndGet(10));
            assertThrows(IllegalStateException.class, first::data,
                    "The displaced encoder buffer must be released immediately");
            coordinator.enqueueWrite(key, state, entryFile, Utf8Codec.encodeCacheKey(key), latest,
                    result -> {
                        completionCalls.incrementAndGet();
                        latestCompleted.countDown();
                    });
            assertThrows(IllegalStateException.class, middle::data,
                    "The second displaced encoder buffer must be released immediately");

            releaseBlocker.countDown();
            assertTrue(latestCompleted.await(5, TimeUnit.SECONDS));
            coordinator.flushAsync().get(5, TimeUnit.SECONDS);

            assertEquals(1, completionCalls.get(), "Only the latest completion must be delivered");
            EntryFileIO.PayloadBuffer stored = fileStore.readPayloadBuffer(entryFile, key);
            assertNotNull(stored);
            Value restored = new Value();
            PayloadCodec.decodeInto(stored.data, stored.offset, stored.length, restored,
                    ModelFactory.metadata(Value.class));
            assertEquals(3, restored.value);
            assertThrows(IllegalStateException.class, latest::data,
                    "The final encoder buffer must be released after persistence");
        } finally {
            releaseBlocker.countDown();
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void wholeCacheClearIsAnOrderingBarrierAcrossAllPojoStripesAndStandaloneWorker() throws Exception {
        File directory = new File(temporaryRoot, "standalone-clear-barrier");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        StandaloneFile standaloneFile = new StandaloneFile(directory, new File(directory, "temporary"));
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 64,
                (file, embeddedKey) -> { });
        Map<String, Object> beforeClear = Map.of("state", "before");
        Map<String, Object> afterClear = Map.of("state", "after");
        CountDownLatch workersStarted = new CountDownLatch(2);
        CountDownLatch releaseWorkers = new CountDownLatch(1);
        CountDownLatch clearCompleted = new CountDownLatch(1);
        CountDownLatch postClearReadCompleted = new CountDownLatch(1);
        CountDownLatch postClearWriteCompleted = new CountDownLatch(1);
        try {
            java.lang.reflect.Method workerForKey = DiskCoordinator.class.getDeclaredMethod("workerForKey", String.class);
            workerForKey.setAccessible(true);
            String firstKey = "clear-stripe-0";
            Object firstWorker = workerForKey.invoke(coordinator, firstKey);
            String secondKey = null;
            for (int i = 1; i < 1000; i++) {
                String candidate = "clear-stripe-" + i;
                if (workerForKey.invoke(coordinator, candidate) != firstWorker) {
                    secondKey = candidate;
                    break;
                }
            }

            coordinator.executeRead(firstKey, () -> {
                workersStarted.countDown();
                try {
                    releaseWorkers.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            if (secondKey != null) {
                coordinator.executeRead(secondKey, () -> {
                    workersStarted.countDown();
                    try {
                        releaseWorkers.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            } else {
                // A one-stripe runtime still exercises the cross-worker standalone fence.
                workersStarted.countDown();
            }
            assertTrue(workersStarted.await(5, TimeUnit.SECONDS));

            coordinator.enqueueStandaloneWrite(standaloneFile, beforeClear,
                    StandaloneCodec.measureEncodedMapSize(beforeClear), null);
            coordinator.enqueueClear(standaloneFile, result -> {
                assertTrue(result.succeeded());
                clearCompleted.countDown();
            });
            coordinator.enqueueStandaloneWrite(standaloneFile, afterClear,
                    StandaloneCodec.measureEncodedMapSize(afterClear),
                    ranges -> postClearWriteCompleted.countDown());
            if (secondKey != null) {
                coordinator.executeRead(secondKey, () -> {
                    assertEquals(0L, clearCompleted.getCount(),
                            "A task on another stripe must not overtake whole-cache clear");
                    postClearReadCompleted.countDown();
                });
            }

            assertFalse(postClearWriteCompleted.await(200, TimeUnit.MILLISECONDS),
                    "post-clear standalone work must remain behind the clear fence");
            assertEquals(1L, clearCompleted.getCount());
            releaseWorkers.countDown();
            coordinator.flushAsync().get(5, TimeUnit.SECONDS);

            assertEquals(0L, clearCompleted.getCount());
            assertEquals(0L, postClearWriteCompleted.getCount());
            if (secondKey != null) {
                assertEquals(0L, postClearReadCompleted.getCount());
            }
            assertEquals(afterClear, standaloneFile.read(),
                    "A standalone write queued after clear must not be deleted by that clear");
        } finally {
            releaseWorkers.countDown();
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void flushReportsStandaloneWorkerFailuresAndNextFlushCanProceed() throws Exception {
        File directory = new File(temporaryRoot, "standalone-worker-failure");
        FileStore fileStore = new FileStore(directory);
        fileStore.initializeDiskUsage(8192L, 0L);
        StandaloneFile standaloneFile = new StandaloneFile(directory, new File(directory, "temporary"));
        DiskCoordinator coordinator = new DiskCoordinator(fileStore, 8192L, 32,
                (file, embeddedKey) -> { });
        try {
            Map<String, Object> invalid = Map.of("unsupported", new Object());
            coordinator.enqueueStandaloneWrite(standaloneFile, invalid, 4, null);
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> coordinator.flushAsync().get(5, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof com.clorabase.clorine.CacheException);

            coordinator.flushAsync().get(5, TimeUnit.SECONDS);
        } finally {
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    @Test
    void queuedSameKeyReadReusesValuePromotedByEarlierQueuedRead() throws Exception {
        final String key = "queued-same-key-read";
        final Cache cache = Clorine.create(new File(temporaryRoot, "queued-read-reuse"),
                new CacheConfig(1, 8192, 4096));
        final CountDownLatch blockerStarted = new CountDownLatch(1);
        final CountDownLatch releaseBlocker = new CountDownLatch(1);
        try {
            cache.put(key, new SmallValue(777));
            // Two medium values exceed the 1 KiB L1 budget while keeping the target on L2.
            cache.put("queued-read-filler-0", new MediumValue(0));
            cache.put("queued-read-filler-1", new MediumValue(1));
            cache.flushAsync().get(10, TimeUnit.SECONDS);

            java.lang.reflect.Field coordinatorField = ClorineCache.class.getDeclaredField("diskCoordinator");
            coordinatorField.setAccessible(true);
            DiskCoordinator coordinator = (DiskCoordinator) coordinatorField.get(cache);
            coordinator.executeRead(key, () -> {
                blockerStarted.countDown();
                try {
                    releaseBlocker.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(blockerStarted.await(5, TimeUnit.SECONDS));

            Future<SmallValue> first = cache.getAsync(key, SmallValue.class);
            Future<SmallValue> second = cache.getAsync(key, SmallValue.class);
            assertFalse(first.isDone());
            assertFalse(second.isDone());
            releaseBlocker.countDown();

            SmallValue firstResult = first.get(10, TimeUnit.SECONDS);
            SmallValue secondResult = second.get(10, TimeUnit.SECONDS);
            assertEquals(777, firstResult.value);
            assertTrue(firstResult == secondResult,
                    "The later queued read should reuse the valid same-version L1 promotion");
        } finally {
            releaseBlocker.countDown();
            cache.close();
        }
    }

    @Test
    void sameKeyAsyncReadsCoalesceQueueUsageAndIsolateWaiterCancellation() throws Exception {
        final String key = "coalesced-queue-key";
        final Cache cache = Clorine.create(new File(temporaryRoot, "coalesced-queue"),
                new CacheConfig(1, 8192, 2));
        final CountDownLatch blockerStarted = new CountDownLatch(1);
        final CountDownLatch releaseBlocker = new CountDownLatch(1);
        try {
            cache.put(key, new SmallValue(777));
            cache.flushAsync().get(10, TimeUnit.SECONDS);
            // Each barrier keeps the shared two-operation queue bounded during fixture setup.
            cache.put("coalesced-queue-filler-0", new MediumValue(0));
            cache.flushAsync().get(10, TimeUnit.SECONDS);
            cache.put("coalesced-queue-filler-1", new MediumValue(1));
            cache.flushAsync().get(10, TimeUnit.SECONDS);

            java.lang.reflect.Field coordinatorField = ClorineCache.class.getDeclaredField("diskCoordinator");
            coordinatorField.setAccessible(true);
            DiskCoordinator coordinator = (DiskCoordinator) coordinatorField.get(cache);
            coordinator.executeRead(key, () -> {
                blockerStarted.countDown();
                try {
                    releaseBlocker.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(blockerStarted.await(5, TimeUnit.SECONDS));

            Future<SmallValue> first = cache.getAsync(key, SmallValue.class);
            Future<SmallValue> second = cache.getAsync(key, SmallValue.class);
            // With a shared queue limit of two, this third request can only be accepted
            // when it joins the first physical read instead of consuming another queue slot.
            Future<SmallValue> third = cache.getAsync(key, SmallValue.class);
            assertFalse(first.isDone());
            assertFalse(second.isDone());
            assertFalse(third.isDone());
            assertTrue(first.cancel(false));
            assertTrue(first.isCancelled());

            releaseBlocker.countDown();
            SmallValue secondResult = second.get(10, TimeUnit.SECONDS);
            SmallValue thirdResult = third.get(10, TimeUnit.SECONDS);
            assertEquals(777, secondResult.value);
            assertSame(secondResult, thirdResult,
                    "All non-cancelled waiters should receive the one physical read result");
        } finally {
            releaseBlocker.countDown();
            cache.close();
        }
    }

    @Test
    void cancellingLastAsyncReadWaiterAllowsFreshRequest() throws Exception {
        final String key = "cancelled-coalesced-key";
        final Cache cache = Clorine.create(new File(temporaryRoot, "cancelled-coalesced"),
                new CacheConfig(1, 8192, 2));
        final CountDownLatch blockerStarted = new CountDownLatch(1);
        final CountDownLatch releaseBlocker = new CountDownLatch(1);
        try {
            cache.put(key, new SmallValue(321));
            cache.flushAsync().get(10, TimeUnit.SECONDS);
            // Flush each insertion because this cache deliberately has a two-operation queue.
            cache.put("cancelled-coalesced-filler-0", new MediumValue(0));
            cache.flushAsync().get(10, TimeUnit.SECONDS);
            cache.put("cancelled-coalesced-filler-1", new MediumValue(1));
            cache.flushAsync().get(10, TimeUnit.SECONDS);

            java.lang.reflect.Field coordinatorField = ClorineCache.class.getDeclaredField("diskCoordinator");
            coordinatorField.setAccessible(true);
            DiskCoordinator coordinator = (DiskCoordinator) coordinatorField.get(cache);
            coordinator.executeRead(key, () -> {
                blockerStarted.countDown();
                try {
                    releaseBlocker.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(blockerStarted.await(5, TimeUnit.SECONDS));

            Future<SmallValue> cancelled = cache.getAsync(key, SmallValue.class);
            assertTrue(cancelled.cancel(false));
            Future<SmallValue> retry = cache.getAsync(key, SmallValue.class);
            assertFalse(retry.isDone());
            releaseBlocker.countDown();
            assertEquals(321, retry.get(10, TimeUnit.SECONDS).value);
            assertTrue(cancelled.isCancelled());
        } finally {
            releaseBlocker.countDown();
            cache.close();
        }
    }

    @Test
    void asyncReadCoalescingDoesNotCrossKeyVersion() throws Exception {
        final String key = "versioned-coalesced-key";
        final Cache cache = Clorine.create(new File(temporaryRoot, "versioned-coalesced"),
                new CacheConfig(1, 8192, 16));
        final CountDownLatch blockerStarted = new CountDownLatch(1);
        final CountDownLatch releaseBlocker = new CountDownLatch(1);
        try {
            cache.put(key, new SmallValue(111));
            cache.flushAsync().get(10, TimeUnit.SECONDS);
            cache.put("versioned-coalesced-filler-0", new MediumValue(0));
            cache.put("versioned-coalesced-filler-1", new MediumValue(1));
            cache.flushAsync().get(10, TimeUnit.SECONDS);

            java.lang.reflect.Field coordinatorField = ClorineCache.class.getDeclaredField("diskCoordinator");
            coordinatorField.setAccessible(true);
            DiskCoordinator coordinator = (DiskCoordinator) coordinatorField.get(cache);
            coordinator.executeRead(key, () -> {
                blockerStarted.countDown();
                try {
                    releaseBlocker.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(blockerStarted.await(5, TimeUnit.SECONDS));

            Future<SmallValue> oldVersion = cache.getAsync(key, SmallValue.class);
            cache.put(key, new SmallValue(222));
            Future<SmallValue> newVersion = cache.getAsync(key, SmallValue.class);
            releaseBlocker.countDown();

            assertEquals(111, oldVersion.get(10, TimeUnit.SECONDS).value);
            assertEquals(222, newVersion.get(10, TimeUnit.SECONDS).value);
        } finally {
            releaseBlocker.countDown();
            cache.close();
        }
    }

    @Test
    void synchronousL2ReadsReturnIndependentPojoInstances() throws Exception {
        Cache cache = Clorine.create(new File(temporaryRoot, "parallel-l2"),
                new CacheConfig(1, 1024, 4096));
        cache.put("hot", new BlockingValue(42));
        cache.flushAsync().get(10, TimeUnit.SECONDS);

        final int readers = 4;
        final CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(readers);
        List<Future<BlockingValue>> results = new ArrayList<Future<BlockingValue>>();
        try {
            for (int i = 0; i < readers; i++) {
                results.add(pool.submit(new Callable<BlockingValue>() {
                    @Override
                    public BlockingValue call() throws Exception {
                        start.await();
                        return cache.get("hot", BlockingValue.class);
                    }
                }));
            }
            start.countDown();
            BlockingValue first = results.get(0).get(10, TimeUnit.SECONDS);
            assertEquals(42, first.value);
            for (int i = 1; i < results.size(); i++) {
                BlockingValue next = results.get(i).get(10, TimeUnit.SECONDS);
                assertEquals(42, next.value);
                assertNotSame(first, next);
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            cache.close();
        }
    }

    @Test
    void closeDrainsPreviouslyAcceptedDiskWrites() throws Exception {
        File directory = new File(temporaryRoot, "close-drains-writes");
        Cache cache = Clorine.create(directory,
                new CacheConfig(1, 1024, 128));
        for (int i = 0; i < 80; i++) {
            cache.put("key-" + i, new BlockingValue(i));
        }
        cache.close();

        Cache reopened = Clorine.create(directory,
                new CacheConfig(1, 1024, 128));
        try {
            for (int i = 0; i < 80; i++) {
                assertEquals(i, reopened.get("key-" + i, BlockingValue.class).value);
            }
        } finally {
            reopened.close();
        }
    }

    @Test
    void concurrentReadersDiscardCorruptL2FilesWithoutDamagingDiskAccounting() throws Exception {
        File directory = new File(temporaryRoot, "concurrent-corrupt-l2");
        final Cache cache = Clorine.create(directory, new CacheConfig(1, 30, 4096));
        cache.put("a", new Value(1));
        cache.flushAsync().get(10, TimeUnit.SECONDS);

        byte[] contents = Files.readAllBytes(cacheFile(directory, "a").toPath());
        contents[contents.length - 5] ^= 0x01; // Corrupt payload while leaving the envelope intact.
        Files.write(cacheFile(directory, "a").toPath(), contents);

        final int readers = 8;
        final CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(readers);
        List<Future<Value>> reads = new ArrayList<Future<Value>>();
        try {
            for (int i = 0; i < readers; i++) {
                reads.add(pool.submit(new Callable<Value>() {
                    @Override
                    public Value call() throws Exception {
                        start.await();
                        return cache.get("a", Value.class);
                    }
                }));
            }
            start.countDown();
            for (Future<Value> read : reads) {
                assertNull(read.get(10, TimeUnit.SECONDS));
            }
            assertFalse(cacheFile(directory, "a").exists());

            // The corrupt file's bytes must be deducted exactly once from disk usage.
            cache.put("b", new Value(2));
            cache.flushAsync().get(10, TimeUnit.SECONDS);
            assertEquals(2, cache.get("b", Value.class).value);
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            cache.close();
        }
    }

    @Test
    void standalonePersistenceRemainsConsistentWithPojoDiskReads() throws Exception {
        File directory = new File(temporaryRoot, "standalone-and-pojo-disk");
        Cache cache = Clorine.create(directory, new CacheConfig(1, 8192, 4096));
        cache.put("pojo", new BlockingValue(42));
        cache.flushAsync().get(10, TimeUnit.SECONDS);

        cache.put("standalone", java.util.Map.of(
                "status", "first", "values", "1,2,3"));
        cache.flushAsync().get(10, TimeUnit.SECONDS);
        java.util.Map<?, ?> first = cache.get("standalone", java.util.Map.class);
        assertEquals("first", first.get("status"));

        cache.put("standalone", java.util.Map.of(
                "status", "second", "values", "4,5,6"));
        cache.flushAsync().get(10, TimeUnit.SECONDS);
        java.util.Map<?, ?> second = cache.get("standalone", java.util.Map.class);
        assertEquals("second", second.get("status"));
        assertEquals(42, cache.get("pojo", BlockingValue.class).value);

        cache.close();
        Cache reopened = Clorine.create(directory, new CacheConfig(1, 8192, 4096));
        try {
            assertEquals("second", ((java.util.Map<?, ?>) reopened.get(
                    "standalone", java.util.Map.class)).get("status"));
            assertEquals(42, reopened.get("pojo", BlockingValue.class).value);
        } finally {
            reopened.close();
        }
    }

    @Test
    void concurrentL2ReadsRemainSafeDuringPutRemoveAndClear() throws Exception {
        final Cache cache = Clorine.create(new File(temporaryRoot, "parallel-l2-mutations"),
                new CacheConfig(1, 8192, 4096));
        cache.put("hot", new Value(0));
        cache.flushAsync().get(10, TimeUnit.SECONDS);

        final int readers = 8;
        final CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(readers + 1);
        List<Future<Void>> tasks = new ArrayList<Future<Void>>();
        try {
            for (int reader = 0; reader < readers; reader++) {
                tasks.add(pool.submit(new Callable<Void>() {
                    @Override
                    public Void call() throws Exception {
                        start.await();
                        for (int i = 0; i < 150; i++) {
                            Value value = cache.get("hot", Value.class);
                            if (value != null && value.value < 0) {
                                throw new AssertionError("Unexpected negative cache value");
                            }
                        }
                        return null;
                    }
                }));
            }
            tasks.add(pool.submit(new Callable<Void>() {
                @Override
                public Void call() throws Exception {
                    start.await();
                    for (int i = 0; i < 100; i++) {
                        cache.put("hot", new Value(i));
                        if (i % 4 == 0) {
                            cache.remove("hot");
                        }
                        if (i % 17 == 0) {
                            cache.put("hot", new Value(i));
                            cache.clear();
                        }
                    }
                    cache.put("hot", new Value(9999));
                    return null;
                }
            }));
            start.countDown();
            for (Future<Void> task : tasks) {
                task.get(30, TimeUnit.SECONDS);
            }
            cache.flushAsync().get(30, TimeUnit.SECONDS);
            assertEquals(9999, cache.get("hot", Value.class).value);
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            cache.close();
        }
    }

    private static File cacheFile(File directory, String key) throws Exception {
        byte[] digest = java.security.MessageDigest.getInstance("SHA-256")
                .digest(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        StringBuilder hex = new StringBuilder();
        for (byte value : digest) {
            hex.append(String.format("%02x", value & 0xFF));
        }
        return new File(new File(directory, "entries"), hex.toString() + ".clor");
    }

    public static final class LargeValue {
        public String body;

        public LargeValue() {
        }

        LargeValue(String body) {
            this.body = body;
        }
    }

    public static final class BlockingValue {
        private static final String PADDING = "x".repeat(2048);
        int value;
        String padding = PADDING;

        public BlockingValue() {
        }

        BlockingValue(int value) {
            this.value = value;
        }
    }

    public static final class SmallValue {
        public int value;

        public SmallValue() {
        }

        SmallValue(int value) {
            this.value = value;
        }
    }

    public static final class MediumValue {
        private static final String PADDING = "m".repeat(600);

        public int value;
        public String padding = PADDING;

        public MediumValue() {
        }

        MediumValue(int value) {
            this.value = value;
        }
    }

    public static final class Value {
        private static final String PADDING = "x".repeat(2048);
        int value;
        String padding = PADDING;

        public Value() {
        }

        Value(int value) {
            this.value = value;
        }




    }
}

package com.clorabase.clorine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class ConcurrencyTest {
    @TempDir
    File temporaryRoot;

    @Test
    void concurrentMutationsAndReadsRemainUsable() throws Exception {
        final Cache cache = Clorine.create(new File(temporaryRoot, "concurrent"),
                new CacheConfig(1024, 8192, 4096));
        final int workers = 8;
        final CountDownLatch ready = new CountDownLatch(workers);
        final CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        for (int worker = 0; worker < workers; worker++) {
            final int workerId = worker;
            pool.execute(new Runnable() {
                @Override
                public void run() {
                    ready.countDown();
                    try {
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
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
            });
        }
        assertTrue(ready.await(5, TimeUnit.SECONDS));
        start.countDown();
        pool.shutdown();
        assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
        cache.flushAsync().get(30, TimeUnit.SECONDS);
        cache.close();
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

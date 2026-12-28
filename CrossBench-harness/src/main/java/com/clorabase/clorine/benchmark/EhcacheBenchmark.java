package com.clorabase.clorine.benchmark;

import com.clorabase.clorine.codecs.ModelFactory;
import com.clorabase.clorine.codecs.PayloadCodec;
import org.ehcache.Cache;
import org.ehcache.CacheManager;
import org.ehcache.PersistentCacheManager;
import org.ehcache.config.builders.CacheConfigurationBuilder;
import org.ehcache.config.builders.CacheManagerBuilder;
import org.ehcache.config.builders.ResourcePoolsBuilder;
import org.ehcache.config.units.EntryUnit;
import org.ehcache.config.units.MemoryUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Ehcache equivalent of Clorine's four synchronous workloads, using the same
 * key distribution, payload, 75/25 mix, mutation batch size, and durability
 * barriers.
 *
 * <p>Configuration mapping (Clorine capacity semantics -> Ehcache):
 * <ul>
 *   <li>memoryRead: Clorine memory-only, {@code cachePreset} byte budget (see
 *       {@link CachePresets}). Ehcache uses a heap tier of budget / weight
 *       entries capped to the 2,048-key working set, which is the same
 *       effective capacity. The small preset overflows on both.</li>
 *   <li>diskRead: Clorine disk cache with a 1 KiB memory tier, so entries never
 *       fit L1 and every get is served from disk. Ehcache uses a disk-only
 *       cache (no heap/offheap tier), so every get is served by its
 *       authoritative disk tier.</li>
 *   <li>diskWrite: Clorine disk cache, 1 KiB memory tier, one put followed by
 *       flushAsync().get(). Ehcache is disk-only and every put is followed by a
 *       barrier on the same ordered executor that performs the disk write.
 *       Both libraries consider the write complete after the FileChannel write
 *       reaches the OS page cache; neither fsyncs per entry.</li>
 *   <li>mix: Clorine disk cache with a {@code cachePreset} memory tier.
 *       Ehcache uses the same heap-entry mapping plus the preset disk tier,
 *       and flushes every 8 mutations.</li>
 *   <li>disk capacity: preset (128 MiB / 512 MiB / 1 GiB) for both, persistent.</li>
 * </ul>
 *
 * <p>Barrier isolation (audit fix): each cache is created by its own
 * {@code CacheManager}, and every disk-backed cache owns a private
 * {@link TrackingExecutionService}. {@code diskWrite} and {@code mix} therefore
 * barrier only their own cache's ordered disk-write executor — no scheduled,
 * unordered, or sibling-cache pools are woken per measured operation, and the
 * memoryRead path instantiates no persistence or tracking service at all.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class EhcacheBenchmark {
    private static final int KEY_COUNT = 2048;
    private static final int KEY_MASK = KEY_COUNT - 1;
    private static final int MAX_MUTATIONS_BEFORE_FLUSH = 8;

    @State(Scope.Benchmark)
    public static class CacheState {
        @Param({"1024"})
        public int payloadBytes;

        @Param({"medium"})
        public String cachePreset;

        Path root;
        // One manager per cache (and one tracking service per disk-backed
        // cache): a drain() barrier touches only the active cache's own
        // ordered disk-write executor, never sibling caches' pools. The
        // memoryRead cache is heap-only: no persistence, no tracking service.
        CacheManager memoryManager;
        TrackingExecutionService diskExecution;
        PersistentCacheManager diskManager;
        TrackingExecutionService writesExecution;
        PersistentCacheManager writesManager;
        TrackingExecutionService mixExecution;
        PersistentCacheManager mixManager;
        Cache<String, BenchmarkRecord> memory;
        Cache<String, BenchmarkRecord> disk;
        Cache<String, BenchmarkRecord> writes;
        Cache<String, BenchmarkRecord> mix;
        BenchmarkRecord record;
        BenchmarkRecord diskSizedRecord;
        String[] memoryKeys;
        String[] diskKeys;
        String[] writeKeys;
        String[] mixKeys;

        @Setup(Level.Trial)
        public void setup() throws Exception {
            root = Files.createTempDirectory("ehcache-jmh-");
            try {
                record = new BenchmarkRecord(42L, payloadBytes);
                // Mirrors Clorine's fixture: every disk entry stays well above the
                // 1 KiB memory tier, so it must be served from disk.
                diskSizedRecord = new BenchmarkRecord(42L, Math.max(payloadBytes, 1024));
                CachePresets preset = CachePresets.resolve(cachePreset);
                // Entry weight in Clorine-encoded bytes, exactly like Caffeine's
                // weigher, so the heap-entry count normalizes to Clorine's budget.
                int entryWeight = PayloadCodec.measureEncodedSize(
                        record, ModelFactory.metadata(BenchmarkRecord.class));
                long heapEntries = heapEntriesFor(preset.memoryKb, entryWeight);

                // Per-cache managers (audit fix: barrier scope isolation):
                // each disk-backed cache owns a private persistence directory
                // and TrackingExecutionService, so drain() can never touch
                // another cache's pools; the heap-only memory cache gets
                // neither persistence nor a tracking service.
                memoryManager = CacheManagerBuilder.newCacheManagerBuilder().build(true);
                diskExecution = new TrackingExecutionService();
                diskManager = persistentManager("disk", diskExecution);
                writesExecution = new TrackingExecutionService();
                writesManager = persistentManager("writes", writesExecution);
                mixExecution = new TrackingExecutionService();
                mixManager = persistentManager("mix", mixExecution);

                memory = createHeap(memoryManager, "memory", heapEntries);
                disk = createDiskOnly(diskManager, "disk", preset.diskKb);
                writes = createDiskOnly(writesManager, "writes", preset.diskKb);
                mix = createTiered(mixManager, "mix", heapEntries, preset.diskKb);

                memoryKeys = createKeys("memory:");
                diskKeys = createKeys("disk:");
                writeKeys = createKeys("write:");
                mixKeys = createKeys("mix:");

                for (String key : memoryKeys) memory.put(key, record);
                for (String key : diskKeys) disk.put(key, diskSizedRecord);
                for (String key : mixKeys) mix.put(key, record);
                // The small preset is over-capacity for the working set, so the
                // earliest-prefilled heap keys may already be evicted; re-put the
                // checked keys so the fixture check reads live entries.
                memory.put(memoryKeys[0], record);
                mix.put(mixKeys[0], record);
                diskExecution.drain();
                mixExecution.drain();
                // "writes" has no prefill; its first barrier runs in diskWrite.

                if (memory.get(memoryKeys[0]) == null
                        || disk.get(diskKeys[0]) == null
                        || mix.get(mixKeys[0]) == null) {
                    throw new IllegalStateException("Benchmark fixture is missing");
                }
            } catch (Exception failure) {
                try {
                    teardown();
                } catch (Exception cleanup) {
                    failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        }

        /**
         * Heap entries matching a Clorine memory byte budget: budget / entry
         * weight, capped to the working set so every preset that fits behaves
         * identically, while an over-capacity preset evicts like Clorine.
         */
        private static long heapEntriesFor(long memoryKb, int entryWeight) {
            long entries = (memoryKb * 1024L) / Math.max(entryWeight, 1);
            if (entries < 1L) {
                return 1L;
            }
            return Math.min(entries, KEY_COUNT);
        }

        private PersistentCacheManager persistentManager(String name, TrackingExecutionService service)
                throws IOException {
            Path directory = Files.createDirectory(root.resolve(name));
            return CacheManagerBuilder.newCacheManagerBuilder()
                    .using(service)
                    .with(CacheManagerBuilder.persistence(directory.toFile()))
                    .build(true);
        }

        private static Cache<String, BenchmarkRecord> createHeap(CacheManager manager, String alias, long entries) {
            return manager.createCache(alias,
                    CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, BenchmarkRecord.class,
                            ResourcePoolsBuilder.newResourcePoolsBuilder().heap(entries, EntryUnit.ENTRIES))
                            .build());
        }

        private static Cache<String, BenchmarkRecord> createDiskOnly(CacheManager manager, String alias, long diskKb) {
            return manager.createCache(alias,
                    CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, BenchmarkRecord.class,
                            ResourcePoolsBuilder.newResourcePoolsBuilder()
                                    .disk(diskKb, MemoryUnit.KB, true))
                            .withDefaultKeySerializer()
                            .withDefaultValueSerializer()
                            .build());
        }

        private static Cache<String, BenchmarkRecord> createTiered(CacheManager manager, String alias,
                long heapEntries, long diskKb) {
            return manager.createCache(alias,
                    CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, BenchmarkRecord.class,
                            ResourcePoolsBuilder.newResourcePoolsBuilder()
                                    .heap(heapEntries, EntryUnit.ENTRIES)
                                    .disk(diskKb, MemoryUnit.KB, true))
                            .withDefaultKeySerializer()
                            .withDefaultValueSerializer()
                            .build());
        }

        private static String[] createKeys(String prefix) {
            String[] keys = new String[KEY_COUNT];
            for (int i = 0; i < keys.length; i++) keys[i] = prefix + i;
            return keys;
        }

        @TearDown(Level.Trial)
        public void teardown() throws Exception {
            Exception failure = null;
            // Flush, close, and stop each disk-backed pair independently; the
            // heap-only memory manager just closes. Every service is stopped
            // even when an earlier step failed, so no worker thread outlives
            // the JMH fork.
            failure = closePair(diskExecution, diskManager, failure);
            failure = closePair(writesExecution, writesManager, failure);
            failure = closePair(mixExecution, mixManager, failure);
            if (memoryManager != null) {
                try {
                    memoryManager.close();
                } catch (Exception e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
            }
            // Ehcache 3.10.x closes its FileChannels but does not unmap the
            // MappedByteBuffers held by its page source. On Windows that keeps
            // ehcache-disk-store.data locked after manager.close(), so immediate
            // recursive deletion can fail even though the benchmark completed.
            // A leftover temp directory is harmless: cleanup must not turn a
            // successful measurement into a failed JMH fork.
            if (root != null) cleanupTempDirectory(root);
            if (failure != null) throw failure;
        }

        /** Drain → close → stop for one disk-backed cache's manager/service pair. */
        private static Exception closePair(TrackingExecutionService service,
                PersistentCacheManager manager, Exception failure) {
            if (service != null) {
                try {
                    service.drain();
                } catch (Exception e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
            }
            if (manager != null) {
                try {
                    manager.close();
                } catch (Exception e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
            }
            if (service != null) {
                try {
                    service.stop();
                } catch (Exception e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
            }
            return failure;
        }

        private static void cleanupTempDirectory(Path root) {
            int attempts = isWindows() ? 3 : 1;
            for (int attempt = 1; attempt <= attempts; attempt++) {
                try {
                    deleteTree(root);
                    return;
                } catch (Exception cleanupFailure) {
                    if (attempt < attempts) {
                        try {
                            Thread.sleep(150L * attempt);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    } else {
                        System.err.println("Ehcache benchmark: deferred temporary-cache cleanup for "
                                + root + " (" + cleanupFailure + ")");
                    }
                }
            }
        }

        private static boolean isWindows() {
            return System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).contains("win");
        }

        private static void deleteTree(Path root) throws IOException {
            Files.walkFileTree(root, new SimpleFileVisitor<Path>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    Files.deleteIfExists(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path dir, IOException error) throws IOException {
                    if (error != null) throw error;
                    Files.deleteIfExists(dir);
                    return FileVisitResult.CONTINUE;
                }
            });
        }
    }

    @State(Scope.Thread)
    public static class WorkerState {
        SplittableRandom random;
        int memoryKeyIndex;
        int diskKeyIndex;
        int writeKeyIndex;
        int mixKeyIndex;
        int mutationsSinceFlush;

        @Setup(Level.Iteration)
        public void setup() {
            long threadId = Thread.currentThread().threadId();
            random = new SplittableRandom(12345L + threadId);
            int workerOffset = (int) (threadId & KEY_MASK);
            memoryKeyIndex = workerOffset;
            diskKeyIndex = workerOffset * 3 & KEY_MASK;
            writeKeyIndex = workerOffset * 5 & KEY_MASK;
            mixKeyIndex = workerOffset * 7 & KEY_MASK;
            mutationsSinceFlush = 0;
        }

        void flushMutationBatchIfNeeded(CacheState state) throws Exception {
            if (++mutationsSinceFlush >= MAX_MUTATIONS_BEFORE_FLUSH) {
                state.mixExecution.drain();
                mutationsSinceFlush = 0;
            }
        }
    }

    /** Distributed L1 hits across a shared 2,048-key memory cache. */
    @Benchmark
    public BenchmarkRecord memoryRead(CacheState state, WorkerState worker) {
        String key = state.memoryKeys[worker.memoryKeyIndex++ & KEY_MASK];
        return state.memory.get(key);
    }

    /** Distributed synchronous L2 reads across a shared 2,048-key disk cache. */
    @Benchmark
    public BenchmarkRecord diskRead(CacheState state, WorkerState worker) {
        String key = state.diskKeys[worker.diskKeyIndex++ & KEY_MASK];
        return state.disk.get(key);
    }

    /** 75% read and 25% write over a distributed disk-backed cache. */
    @Benchmark
    public BenchmarkRecord mix(CacheState state, WorkerState worker) throws Exception {
        String key = state.mixKeys[worker.mixKeyIndex++ & KEY_MASK];
        int choice = worker.random.nextInt(100);
        if (choice < 75) {
            return state.mix.get(key);
        }
        state.mix.put(key, state.record);
        worker.flushMutationBatchIfNeeded(state);
        return null;
    }

    /** One disk write followed by a durability barrier. */
    @Benchmark
    public void diskWrite(CacheState state, WorkerState worker) throws Exception {
        String key = state.writeKeys[worker.writeKeyIndex++ & KEY_MASK];
        state.writes.put(key, state.diskSizedRecord);
        state.writesExecution.drain();
    }
}
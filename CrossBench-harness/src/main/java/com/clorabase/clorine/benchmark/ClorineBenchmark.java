package com.clorabase.clorine.benchmark;

import com.clorabase.clorine.Cache;
import com.clorabase.clorine.CacheConfig;
import com.clorabase.clorine.Clorine;
import com.clorabase.clorine.TypedCache;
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
import java.util.Arrays;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Synchronous cache benchmarks: memory read, disk read, mixed access, and disk write.
 * Cache sizes follow the {@code cachePreset} JMH parameter (small, medium, large);
 * Caffeine and Ehcache normalize to the same Clorine byte budgets.
 * Read fixtures use distributed keys to avoid measuring a single hot key.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class ClorineBenchmark {
    private static final int KEY_COUNT = 2048;
    private static final int KEY_MASK = KEY_COUNT - 1;
    private static final int MAX_MUTATIONS_BEFORE_FLUSH = 8;
    private static final int MAX_PENDING_OPERATIONS = 4096;

    @State(Scope.Benchmark)
    public static class CacheState {
        @Param({"1024"})
        public int payloadBytes;

        @Param({"medium"})
        public String cachePreset;

        Path root;
        Cache memory;
        TypedCache<BenchmarkRecord> memoryTyped;
        Cache disk;
        Cache writes;
        Cache mix;
        BenchmarkRecord record;
        BenchmarkRecord diskSizedRecord;
        String[] memoryKeys;
        String[] diskKeys;
        String[] writeKeys;
        String[] mixKeys;

        @Setup(Level.Trial)
        public void setup() throws Exception {
            root = Files.createTempDirectory("clorine-jmh-");
            try {
                record = new BenchmarkRecord(42L, payloadBytes);
                // Ensure every disk read stays in L2 even for the 256-byte smoke fixture.
                diskSizedRecord = new BenchmarkRecord(42L, Math.max(payloadBytes, 1024));

                CachePresets preset = CachePresets.resolve(cachePreset);

                memory = createMemoryOnly(preset.memoryKb, preset.diskKb);
                disk = createDisk("disk", 1L, preset.diskKb);
                writes = createDisk("writes", 1L, preset.diskKb);
                mix = createDisk("mix", preset.memoryKb, preset.diskKb);

                memoryKeys = createKeys("memory:");
                diskKeys = createKeys("disk:");
                writeKeys = createKeys("write:");
                mixKeys = createKeys("mix:");

                for (String key : memoryKeys) memory.put(key, record);
                memoryTyped = memory.typed(BenchmarkRecord.class);
                for (String key : diskKeys) disk.put(key, diskSizedRecord);
                for (String key : mixKeys) mix.put(key, record);
                // The small preset is over-capacity for the working set, so the
                // earliest-prefilled keys may already be evicted; re-put the
                // checked keys so the fixture check reads live entries. Harmless
                // for presets where the working set fits.
                memory.put(memoryKeys[0], record);
                mix.put(mixKeys[0], record);

                disk.flushAsync().get();
                mix.flushAsync().get();

                if (memory.get(memoryKeys[0], BenchmarkRecord.class) == null
                        || disk.get(diskKeys[0], BenchmarkRecord.class) == null
                        || mix.get(mixKeys[0], BenchmarkRecord.class) == null) {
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

        private Cache createMemoryOnly(long memoryCapacityKb, long diskCapacityKb) {
            return Clorine.createMemoryOnly(new CacheConfig(
                    memoryCapacityKb, diskCapacityKb, MAX_PENDING_OPERATIONS));
        }

        private Cache createDisk(String name, long memoryCapacityKb, long diskCapacityKb) throws IOException {
            Path directory = Files.createDirectory(root.resolve(name));
            return Clorine.create(directory.toFile(), new CacheConfig(
                    memoryCapacityKb, diskCapacityKb, MAX_PENDING_OPERATIONS));
        }

        private static String[] createKeys(String prefix) {
            String[] keys = new String[KEY_COUNT];
            for (int i = 0; i < keys.length; i++) keys[i] = prefix + i;
            return keys;
        }

        @TearDown(Level.Trial)
        public void teardown() throws Exception {
            Exception failure = null;
            for (Cache cache : new Cache[] { memory, disk, writes, mix }) {
                if (cache == null) continue;
                try {
                    cache.flushAsync().get();
                } catch (Exception e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
                try {
                    cache.close();
                } catch (Exception e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
            }
            try {
                if (root != null) {
                    Files.walkFileTree(root, new SimpleFileVisitor<Path>() {
                        @Override
                        public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                            Files.delete(file);
                            return FileVisitResult.CONTINUE;
                        }

                        @Override
                        public FileVisitResult postVisitDirectory(Path dir, IOException error) throws IOException {
                            if (error != null) throw error;
                            Files.delete(dir);
                            return FileVisitResult.CONTINUE;
                        }
                    });
                }
            } catch (Exception e) {
                if (failure == null) failure = e;
                else failure.addSuppressed(e);
            }
            if (failure != null) throw failure;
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

        void flushMutationBatchIfNeeded(Cache cache) throws Exception {
            if (++mutationsSinceFlush >= MAX_MUTATIONS_BEFORE_FLUSH) {
                cache.flushAsync().get();
                mutationsSinceFlush = 0;
            }
        }
    }

    /** Distributed L1 hits through Clorine's homogeneous typed facade. */
    @Benchmark
    public BenchmarkRecord memoryRead(CacheState state, WorkerState worker) {
        String key = state.memoryKeys[worker.memoryKeyIndex++ & KEY_MASK];
        return state.memoryTyped.get(key);
    }

    /** Distributed synchronous L2 reads across a shared 2,048-key disk cache. */
    @Benchmark
    public BenchmarkRecord diskRead(CacheState state, WorkerState worker) {
        String key = state.diskKeys[worker.diskKeyIndex++ & KEY_MASK];
        return state.disk.get(key, BenchmarkRecord.class);
    }

    /** 75% read and 25% write over a distributed disk-backed cache. */
    @Benchmark
    public BenchmarkRecord mix(CacheState state, WorkerState worker) throws Exception {
        String key = state.mixKeys[worker.mixKeyIndex++ & KEY_MASK];
        int choice = worker.random.nextInt(100);
        if (choice < 75) {
            return state.mix.get(key, BenchmarkRecord.class);
        }
        state.mix.put(key, state.record);
        worker.flushMutationBatchIfNeeded(state.mix);
        return null;
    }

    /** One disk write followed by a durability barrier. */
    @Benchmark
    public void diskWrite(CacheState state, WorkerState worker) throws Exception {
        String key = state.writeKeys[worker.writeKeyIndex++ & KEY_MASK];
        state.writes.put(key, state.diskSizedRecord);
        state.writes.flushAsync().get();
    }

    /** Fixed POJO model shared by all benchmark workloads. */
    public static final class BenchmarkRecord {
        private long id;
        private int revision;
        private boolean enabled;
        private float score;
        private String body;
        private int[] samples;
        private String[] labels;

        public BenchmarkRecord() {
        }

        BenchmarkRecord(long id, int payloadBytes) {
            this.id = id;
            this.revision = 3;
            this.enabled = true;
            this.score = 98.75f;
            char[] content = new char[payloadBytes];
            Arrays.fill(content, 'x');
            this.body = new String(content);
            this.samples = new int[] { 1, 2, 3, 5, 8, 13, 21, 34 };
            this.labels = new String[] { "benchmark", "clorine", "payload" };
        }
    }
}

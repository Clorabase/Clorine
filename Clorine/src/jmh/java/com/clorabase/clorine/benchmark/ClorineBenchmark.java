package com.clorabase.clorine.benchmark;

import com.clorabase.clorine.Cache;
import com.clorabase.clorine.CacheConfig;
import com.clorabase.clorine.Clorine;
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
    private static final int KEY_STRIDE = 97;
    private static final int WORKER_KEY_OFFSET = 251;
    private static final int MAX_MUTATIONS_BEFORE_FLUSH = 8;
    private static final long DISK_CAPACITY_KB = 512L * 1024L;
    private static final int MAX_PENDING_OPERATIONS = 4096;

    @State(Scope.Benchmark)
    public abstract static class AbstractCacheState {
        @Param({"1024"})
        public int payloadBytes;

        Path root;
        Cache cache;
        BenchmarkRecord record;
        String[] keys;

        protected final void initializeMemory(String keyPrefix, BenchmarkRecord fixture) throws Exception {
            try {
                record = fixture;
                cache = createMemoryOnly(64L * 1024L);
                keys = createKeys(keyPrefix);
                for (String key : keys) cache.put(key, record);

                if (cache.get(keys[0], BenchmarkRecord.class) == null) {
                    throw new IllegalStateException("Memory benchmark fixture is missing");
                }
            } catch (Exception failure) {
                cleanupAfterSetupFailure(failure);
                throw failure;
            }
        }

        protected final void initializeDisk(
                String cacheName,
                long memoryCapacityKb,
                String keyPrefix,
                BenchmarkRecord fixture) throws Exception {
            try {
                record = fixture;
                root = Files.createTempDirectory("clorine-jmh-");
                Path directory = Files.createDirectory(root.resolve(cacheName));
                cache = Clorine.create(directory.toFile(), new CacheConfig(
                        memoryCapacityKb, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
                keys = createKeys(keyPrefix);
                for (String key : keys) cache.put(key, record);

                cache.flushAsync().get();
                if (cache.get(keys[0], BenchmarkRecord.class) == null) {
                    throw new IllegalStateException("Disk benchmark fixture is missing");
                }
            } catch (Exception failure) {
                cleanupAfterSetupFailure(failure);
                throw failure;
            }
        }

        private Cache createMemoryOnly(long memoryCapacityKb) {
            return Clorine.createMemoryOnly(new CacheConfig(
                    memoryCapacityKb, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
        }

        private static String[] createKeys(String prefix) {
            String[] keys = new String[KEY_COUNT];
            for (int i = 0; i < keys.length; i++) keys[i] = prefix + i;
            return keys;
        }

        private void cleanupAfterSetupFailure(Exception failure) {
            try {
                teardown();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
        }

        @TearDown(Level.Trial)
        public void teardown() throws Exception {
            Exception failure = null;
            if (cache != null) {
                try {
                    cache.flushAsync().get();
                } catch (Exception e) {
                    failure = e;
                }
                try {
                    cache.close();
                } catch (Exception e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
                cache = null;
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
                    root = null;
                }
            } catch (Exception e) {
                if (failure == null) failure = e;
                else failure.addSuppressed(e);
            }
            if (failure != null) throw failure;
        }
    }

    @State(Scope.Benchmark)
    public static class MemoryReadState extends AbstractCacheState {
        @Setup(Level.Trial)
        public void setup() throws Exception {
            initializeMemory("memory:", new BenchmarkRecord(42L, payloadBytes));
        }
    }

    @State(Scope.Benchmark)
    public static class DiskReadState extends AbstractCacheState {
        @Setup(Level.Trial)
        public void setup() throws Exception {
            initializeDisk("disk", 1L, "disk:",
                    new BenchmarkRecord(42L, Math.max(payloadBytes, 1024)));
        }
    }

    @State(Scope.Benchmark)
    public static class MixState extends AbstractCacheState {
        @Setup(Level.Trial)
        public void setup() throws Exception {
            initializeDisk("mix", 128L * 1024L, "mix:",
                    new BenchmarkRecord(42L, payloadBytes));
        }
    }

    @State(Scope.Benchmark)
    public static class DiskWriteState extends AbstractCacheState {
        @Setup(Level.Trial)
        public void setup() throws Exception {
            initializeDisk("writes", 1L, "write:",
                    new BenchmarkRecord(42L, Math.max(payloadBytes, 1024)));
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
            // Thread IDs are usually consecutive. Multiplying by an odd value
            // spaces adjacent workers across the key space instead of assigning
            // them adjacent keys. Every workload advances by a coprime stride.
            int workerOffset = (int) (threadId * (long) WORKER_KEY_OFFSET & KEY_MASK);
            memoryKeyIndex = workerOffset;
            diskKeyIndex = workerOffset;
            writeKeyIndex = workerOffset;
            mixKeyIndex = workerOffset;
            mutationsSinceFlush = 0;
        }

        int nextMemoryKeyIndex() {
            int index = memoryKeyIndex;
            memoryKeyIndex = (index + KEY_STRIDE) & KEY_MASK;
            return index;
        }

        int nextDiskKeyIndex() {
            int index = diskKeyIndex;
            diskKeyIndex = (index + KEY_STRIDE) & KEY_MASK;
            return index;
        }

        int nextWriteKeyIndex() {
            int index = writeKeyIndex;
            writeKeyIndex = (index + KEY_STRIDE) & KEY_MASK;
            return index;
        }

        int nextMixKeyIndex() {
            int index = mixKeyIndex;
            mixKeyIndex = (index + KEY_STRIDE) & KEY_MASK;
            return index;
        }

        void flushMutationBatchIfNeeded(Cache cache) throws Exception {
            if (++mutationsSinceFlush >= MAX_MUTATIONS_BEFORE_FLUSH) {
                cache.flushAsync().get();
                mutationsSinceFlush = 0;
            }
        }
    }

    /** Distributed L1 hits across a shared 2,048-key memory cache. */
    @Benchmark
    public BenchmarkRecord memoryRead(MemoryReadState state, WorkerState worker) {
        String key = state.keys[worker.nextMemoryKeyIndex()];
        return state.cache.get(key, BenchmarkRecord.class);
    }

    /** Distributed synchronous L2 reads across a shared 2,048-key disk cache. */
    @Benchmark
    public BenchmarkRecord diskRead(DiskReadState state, WorkerState worker) {
        String key = state.keys[worker.nextDiskKeyIndex()];
        return state.cache.get(key, BenchmarkRecord.class);
    }

    /** 75% read and 25% write over a distributed disk-backed cache. */
    @Benchmark
    public BenchmarkRecord mix(MixState state, WorkerState worker) throws Exception {
        String key = state.keys[worker.nextMixKeyIndex()];
        int choice = worker.random.nextInt(100);
        if (choice < 75) {
            return state.cache.get(key, BenchmarkRecord.class);
        }
        state.cache.put(key, state.record);
        worker.flushMutationBatchIfNeeded(state.cache);
        return null;
    }

    /** One disk write followed by a durability barrier. */
    @Benchmark
    public void diskWrite(DiskWriteState state, WorkerState worker) throws Exception {
        String key = state.keys[worker.nextWriteKeyIndex()];
        state.cache.put(key, state.record);
        state.cache.flushAsync().get();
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

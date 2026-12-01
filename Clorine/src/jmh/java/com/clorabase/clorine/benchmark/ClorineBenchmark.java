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
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * JMH workloads for distributed cache access and a representative 80/15/5 mix.
 * Every read workload rotates across a distributed key set. The former hot-key
 * memory-read and generic mixed workloads are replaced by distributed reads and
 * an explicitly defined {@code mix} workload.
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
    private static final long DISK_CAPACITY_KB = 512L * 1024L;
    private static final int MAX_PENDING_OPERATIONS = 4096;
    private static final int STANDALONE_KEY_COUNT = 256;
    private static final int STANDALONE_KEY_MASK = STANDALONE_KEY_COUNT - 1;
    private static final int STANDALONE_MIX_KEY_COUNT = 64;
    private static final int STANDALONE_MIX_KEY_MASK = STANDALONE_MIX_KEY_COUNT - 1;

    @State(Scope.Benchmark)
    public static class CacheState {
        @Param({"1024"})
        public int payloadBytes;

        Path root;
        Cache memory;
        Cache disk;
        Cache writes;
        Cache mix;
        Cache standaloneStrings;
        Cache standaloneArrays;
        Cache standaloneMaps;
        Cache standaloneMix;
        Cache standaloneDisk;
        Cache standaloneDiskUpdate;
        BenchmarkRecord record;
        String[] memoryKeys;
        String[] diskKeys;
        String[] writeKeys;
        String[] mixKeys;
        String[] standaloneStringKeys;
        String[] standaloneArrayKeys;
        String[] standaloneMapKeys;
        String[] standaloneMixKeys;
        String[] standaloneDiskKeys;
        String standaloneStringPayload;
        int[] standaloneArrayPayload;
        String standaloneSmallPayload;
        String[] standaloneUpdateValues;

        @Setup(Level.Trial)
        public void setup() throws Exception {
            root = Files.createTempDirectory("clorine-jmh-");
            try {
                record = new BenchmarkRecord(42L, payloadBytes);
                BenchmarkRecord diskRecord = new BenchmarkRecord(42L, Math.max(payloadBytes, 1024));
                memory = createMemoryOnly(64L * 1024L);
                // Keep encoded disk values larger than the 1 KiB L1 tier, including smoke runs.
                disk = createDisk("disk", 1L);
                writes = createDisk("writes", 64L * 1024L);
                mix = createDisk("mix", 128L * 1024L);
                standaloneStrings = createMemoryOnly(64L * 1024L);
                standaloneArrays = createMemoryOnly(64L * 1024L);
                standaloneMaps = createMemoryOnly(64L * 1024L);
                standaloneMix = createMemoryOnly(64L * 1024L);
                standaloneDisk = createDisk("standalone-disk", 64L * 1024L);
                standaloneDiskUpdate = createDisk("standalone-disk-update", 64L * 1024L);

                memoryKeys = createKeys("memory:");
                diskKeys = createKeys("disk:");
                writeKeys = createKeys("write:");
                mixKeys = createKeys("mix:");
                standaloneStringKeys = createStandaloneKeys("standalone-string:", STANDALONE_KEY_COUNT);
                standaloneArrayKeys = createStandaloneKeys("standalone-array:", STANDALONE_KEY_COUNT);
                standaloneMapKeys = createStandaloneKeys("standalone-map:", STANDALONE_KEY_COUNT);
                standaloneMixKeys = createStandaloneKeys("standalone-mix:", STANDALONE_MIX_KEY_COUNT);
                standaloneDiskKeys = createStandaloneKeys("standalone-disk:", STANDALONE_MIX_KEY_COUNT);
                standaloneStringPayload = "s".repeat(payloadBytes);
                standaloneArrayPayload = new int[512];
                for (int i = 0; i < standaloneArrayPayload.length; i++) standaloneArrayPayload[i] = i;
                standaloneSmallPayload = "mix-" + "x".repeat(124);
                standaloneUpdateValues = new String[256];
                for (int i = 0; i < standaloneUpdateValues.length; i++) {
                    standaloneUpdateValues[i] = ("u" + String.format(java.util.Locale.ROOT, "%08d", i))
                            + "x".repeat(119);
                }

                for (String key : memoryKeys) memory.put(key, record);
                for (String key : diskKeys) disk.put(key, diskRecord);
                for (String key : mixKeys) mix.put(key, record);
                for (String key : standaloneStringKeys) standaloneStrings.put(key, standaloneStringPayload);
                for (String key : standaloneArrayKeys) standaloneArrays.put(key, standaloneArrayPayload);
                Map<String, Object> standaloneMapValue = new HashMap<String, Object>();
                standaloneMapValue.put("body", standaloneStringPayload);
                standaloneMapValue.put("samples", new int[128]);
                for (String key : standaloneMapKeys) standaloneMaps.put(key, standaloneMapValue);
                for (String key : standaloneMixKeys) standaloneMix.put(key, standaloneSmallPayload);
                for (String key : standaloneDiskKeys) standaloneDisk.put(key, standaloneSmallPayload);

                Map<String, Object> largeStandaloneNamespace = new HashMap<String, Object>();
                String largeValue = "b".repeat(1024);
                for (int i = 0; i < 2048; i++) {
                    largeStandaloneNamespace.put(String.format(java.util.Locale.ROOT, "bulk-%04d", i), largeValue);
                }
                standaloneDiskUpdate.put("bulk", largeStandaloneNamespace);
                standaloneDiskUpdate.put("counter", standaloneUpdateValues[0]);

                memory.flushAsync().get();
                disk.flushAsync().get();
                mix.flushAsync().get();
                standaloneDisk.flushAsync().get();
                standaloneDiskUpdate.flushAsync().get();

                if (memory.get(memoryKeys[0], BenchmarkRecord.class) == null
                        || disk.get(diskKeys[0], BenchmarkRecord.class) == null
                        || standaloneStrings.get(standaloneStringKeys[0], String.class) == null
                        || standaloneArrays.get(standaloneArrayKeys[0], int[].class) == null
                        || standaloneMaps.get(standaloneMapKeys[0], Map.class) == null) {
                    throw new IllegalStateException("Distributed read fixture is missing");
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

        private Cache createMemoryOnly(long memoryCapacityKb) {
            return Clorine.createMemoryOnly(new CacheConfig(
                    memoryCapacityKb, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
        }

        private Cache createDisk(String name, long memoryCapacityKb) throws IOException {
            Path directory = Files.createDirectory(root.resolve(name));
            return Clorine.create(directory.toFile(), new CacheConfig(
                    memoryCapacityKb, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
        }

        private static String[] createKeys(String prefix) {
            String[] keys = new String[KEY_COUNT];
            for (int i = 0; i < keys.length; i++) keys[i] = prefix + i;
            return keys;
        }

        private static String[] createStandaloneKeys(String prefix, int count) {
            String[] keys = new String[count];
            for (int i = 0; i < keys.length; i++) keys[i] = prefix + i;
            return keys;
        }

        @TearDown(Level.Trial)
        public void teardown() throws Exception {
            Exception failure = null;
            for (Cache cache : new Cache[] { memory, disk, writes, mix,
                    standaloneStrings, standaloneArrays, standaloneMaps, standaloneMix, standaloneDisk,
                    standaloneDiskUpdate }) {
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
        int standaloneStringKeyIndex;
        int standaloneArrayKeyIndex;
        int standaloneMapKeyIndex;
        int standaloneMixKeyIndex;
        int standaloneDiskKeyIndex;
        int standaloneUpdateValueIndex;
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
            standaloneStringKeyIndex = workerOffset & STANDALONE_KEY_MASK;
            standaloneArrayKeyIndex = workerOffset * 5 & STANDALONE_KEY_MASK;
            standaloneMapKeyIndex = workerOffset * 3 & STANDALONE_KEY_MASK;
            standaloneMixKeyIndex = workerOffset & STANDALONE_MIX_KEY_MASK;
            standaloneDiskKeyIndex = workerOffset * 3 & STANDALONE_MIX_KEY_MASK;
            standaloneUpdateValueIndex = workerOffset;
            mutationsSinceFlush = 0;
        }

        void flushMutationBatchIfNeeded(Cache cache) throws Exception {
            if (++mutationsSinceFlush >= MAX_MUTATIONS_BEFORE_FLUSH) {
                cache.flushAsync().get();
                mutationsSinceFlush = 0;
            }
        }
    }

    /** Distributed L1 hits across a shared 2,048-key cache. */
    @Benchmark
    public BenchmarkRecord memoryGetDistributed(CacheState state, WorkerState worker) {
        String key = state.memoryKeys[worker.memoryKeyIndex++ & KEY_MASK];
        return state.memory.get(key, BenchmarkRecord.class);
    }

    /** Distributed L2 reads across a shared 2,048-key cache. */
    @Benchmark
    public BenchmarkRecord diskGetDistributed(CacheState state, WorkerState worker) {
        String key = state.diskKeys[worker.diskKeyIndex++ & KEY_MASK];
        return state.disk.get(key, BenchmarkRecord.class);
    }

    /** Asynchronous distributed L2 reads across the same 2,048-key fixture. */
    @Benchmark
    public BenchmarkRecord diskGetAsyncDistributed(CacheState state, WorkerState worker) throws Exception {
        String key = state.diskKeys[worker.diskKeyIndex++ & KEY_MASK];
        return state.disk.getAsync(key, BenchmarkRecord.class).get();
    }

    /** One distributed-key write followed by a durability/visibility barrier. */
    @Benchmark
    public void putAndFlush(CacheState state, WorkerState worker) throws Exception {
        String key = state.writeKeys[worker.writeKeyIndex++ & KEY_MASK];
        state.writes.put(key, state.record);
        state.writes.flushAsync().get();
    }

    /**
     * Mixed workload: 80% reads, 15% writes, and 5% removals over 2,048 keys.
     * Mutations are flushed in small per-worker batches to avoid one fsync per operation
     * while keeping the bounded disk queue below its configured capacity.
     */
    @Benchmark
    public BenchmarkRecord mix(CacheState state, WorkerState worker) throws Exception {
        String key = state.mixKeys[worker.mixKeyIndex++ & KEY_MASK];
        int choice = worker.random.nextInt(100);
        if (choice < 80) {
            return state.mix.get(key, BenchmarkRecord.class);
        }
        if (choice < 95) {
            state.mix.put(key, state.record);
        } else {
            state.mix.remove(key);
        }
        worker.flushMutationBatchIfNeeded(state.mix);
        return null;
    }

    /** Lock-free immutable standalone String reads across 256 keys. */
    @Benchmark
    public String standaloneGetDistributed(CacheState state, WorkerState worker) {
        String key = state.standaloneStringKeys[worker.standaloneStringKeyIndex++ & STANDALONE_KEY_MASK];
        return state.standaloneStrings.get(key, String.class);
    }

    /** Defensive-copy reads of standalone primitive arrays across 256 keys. */
    @Benchmark
    public int[] standaloneArrayGetDistributed(CacheState state, WorkerState worker) {
        String key = state.standaloneArrayKeys[worker.standaloneArrayKeyIndex++ & STANDALONE_KEY_MASK];
        return state.standaloneArrays.get(key, int[].class);
    }

    /** Recursive defensive-copy reads of nested standalone maps. */
    @Benchmark
    public Map standaloneMapGetDistributed(CacheState state, WorkerState worker) {
        String key = state.standaloneMapKeys[worker.standaloneMapKeyIndex++ & STANDALONE_KEY_MASK];
        return state.standaloneMaps.get(key, Map.class);
    }

    /** Standalone 80/15/5 read/write/remove workload over a shared in-memory map. */
    @Benchmark
    public String standaloneMix(CacheState state, WorkerState worker) {
        String key = state.standaloneMixKeys[worker.standaloneMixKeyIndex++ & STANDALONE_MIX_KEY_MASK];
        int choice = worker.random.nextInt(100);
        if (choice < 80) {
            return state.standaloneMix.get(key, String.class);
        }
        if (choice < 95) {
            state.standaloneMix.put(key, state.standaloneSmallPayload);
        } else {
            state.standaloneMix.remove(key);
        }
        return null;
    }

    /** Eight completed standalone snapshots; same-epoch writes may be coalesced by the worker. */
    @Benchmark
    @OperationsPerInvocation(8)
    public void standaloneDiskPutBatch(CacheState state, WorkerState worker) throws Exception {
        for (int i = 0; i < 8; i++) {
            String key = state.standaloneDiskKeys[worker.standaloneDiskKeyIndex++ & STANDALONE_MIX_KEY_MASK];
            state.standaloneDisk.put(key, state.standaloneSmallPayload);
        }
        state.standaloneDisk.flushAsync().get();
    }

    /**
     * One completed same-encoded-size update in a large standalone namespace. This isolates
     * fixed-width in-place persistence from same-epoch snapshot coalescing.
     */
    @Benchmark
    @Threads(1)
    public void standaloneDiskFixedSizeUpdate(CacheState state, WorkerState worker) throws Exception {
        String value = state.standaloneUpdateValues[
                worker.standaloneUpdateValueIndex++ & (state.standaloneUpdateValues.length - 1)];
        state.standaloneDiskUpdate.put("counter", value);
        state.standaloneDiskUpdate.flushAsync().get();
    }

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

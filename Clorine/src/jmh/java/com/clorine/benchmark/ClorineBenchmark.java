package com.clorine.benchmark;

import com.clorabase.clorine.Cache;
import com.clorabase.clorine.Clorine;
import com.clorabase.clorine.CacheConfig;

import org.openjdk.jmh.annotations.*;
import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** One public API operation per invocation; JMH owns timing and worker threads. */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class ClorineBenchmark {
    @State(Scope.Benchmark)
    public static class CacheState {
        @Param({"1024"})
        public int payloadBytes;
        Path root;
        Cache memory;
        Cache disk;
        Cache writes;
        Cache mixed;
        BenchmarkRecord record;
        String[] keys;
        String[] memoryKeys;

        @Setup(Level.Trial)
        public void setup() throws Exception {
            root = Files.createTempDirectory("clorine-jmh-");
            try {
                record = new BenchmarkRecord(42L, payloadBytes);
                memory = create("memory", 64L * 1024L);
                // A serialized record cannot fit: repeated reads remain L2 reads.
                disk = create("disk", 1L);
                writes = create("writes", 64L * 1024L);
                mixed = create("mixed", 128L * 1024L);
                memory.put("hot", record);
                memoryKeys = new String[256];
                for (int i = 0; i < memoryKeys.length; i++) {
                    memoryKeys[i] = "memory:" + i;
                    memory.put(memoryKeys[i], record);
                }
                disk.put("hot", record);
                keys = new String[256];
                for (int i = 0; i < keys.length; i++) {
                    keys[i] = "mixed:" + i;
                    mixed.put(keys[i], record);
                }
                memory.flushAsync().get();
                disk.flushAsync().get();
                mixed.flushAsync().get();
                if (memory.get("hot", BenchmarkRecord.class) == null
                        || disk.get("hot", BenchmarkRecord.class) == null) {
                    throw new IllegalStateException("Read fixture is missing");
                }
            } catch (Exception e) {
                try { teardown(); } catch (Exception cleanup) { e.addSuppressed(cleanup); }
                throw e;
            }
        }

        private Cache create(String name, long memoryKb) throws IOException {
            Path dir = Files.createDirectory(root.resolve(name));
            return Clorine.create(dir.toFile(),
                    new CacheConfig(memoryKb, 512L * 1024L, 4096));
        }

        @TearDown(Level.Trial)
        public void teardown() throws Exception {
            Exception failure = null;
            for (Cache cache : new Cache[] { memory, disk, writes, mixed }) {
                if (cache == null) continue;
                try { cache.flushAsync().get(); }
                catch (Exception e) { if (failure == null) failure = e; else failure.addSuppressed(e); }
                try { cache.close(); }
                catch (Exception e) { if (failure == null) failure = e; else failure.addSuppressed(e); }
            }
            try {
                if (root != null) Files.walkFileTree(root, new SimpleFileVisitor<Path>() {
                    @Override public FileVisitResult visitFile(Path file, BasicFileAttributes attrs)
                            throws IOException {
                        Files.delete(file);
                        return FileVisitResult.CONTINUE;
                    }
                    @Override public FileVisitResult postVisitDirectory(Path dir, IOException error)
                            throws IOException {
                        if (error != null) throw error;
                        Files.delete(dir);
                        return FileVisitResult.CONTINUE;
                    }
                });
            } catch (Exception e) { if (failure == null) failure = e; else failure.addSuppressed(e); }
            if (failure != null) throw failure;
        }
    }

    @State(Scope.Thread)
    public static class WorkerState {
        private static final int MAX_MUTATIONS_BEFORE_FLUSH = 8;

        Random random;
        int memoryKeyIndex;
        int mutationsSinceFlush;

        @Setup(Level.Iteration)
        public void setup() {
            random = new Random(12345L + Thread.currentThread().getId());
            memoryKeyIndex = (int) (Thread.currentThread().getId() & 255L);
            mutationsSinceFlush = 0;
        }

        void flushMutationBatchIfNeeded(Cache cache) throws Exception {
            if (++mutationsSinceFlush >= MAX_MUTATIONS_BEFORE_FLUSH) {
                cache.flushAsync().get();
                mutationsSinceFlush = 0;
            }
        }
    }

    @Benchmark
    public BenchmarkRecord memoryGet(CacheState state) {
        return state.memory.get("hot", BenchmarkRecord.class);
    }

    /** Shared memory cache with per-thread key rotation to measure distributed L1 contention. */
    @Benchmark
    public BenchmarkRecord memoryGetDistributed(CacheState state, WorkerState worker) {
        String key = state.memoryKeys[worker.memoryKeyIndex++ & 255];
        return state.memory.get(key, BenchmarkRecord.class);
    }

    @Benchmark
    public BenchmarkRecord diskGet(CacheState state) {
        return state.disk.get("hot", BenchmarkRecord.class);
    }

    @Benchmark
    public BenchmarkRecord diskGetAsync(CacheState state) throws Exception {
        return state.disk.getAsync("hot", BenchmarkRecord.class).get();
    }

    @Benchmark
    public void putAndFlush(CacheState state) throws Exception {
        state.writes.put("write", state.record);
        state.writes.flushAsync().get();
    }

    /**
     * Shared-cache concurrent workload: 80% reads, 15% writes and 5% removals.
     * Each JMH worker owns its mutation batch counter. A worker flushes after eight
     * mutations rather than after every mutation, allowing disk operations from
     * different workers to overlap while keeping the bounded disk queue well below
     * its 4096-operation capacity, even with the runner's maximum of 256 threads.
     */
    @Benchmark
    public BenchmarkRecord mixed(CacheState state, WorkerState worker) throws Exception {
        String key = state.keys[worker.random.nextInt(state.keys.length)];
        int choice = worker.random.nextInt(100);
        if (choice < 80) {
            return state.mixed.get(key, BenchmarkRecord.class);
        }
        if (choice < 95) {
            state.mixed.put(key, state.record);
        } else {
            state.mixed.remove(key);
        }
        worker.flushMutationBatchIfNeeded(state.mixed);
        return null;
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
            this(0L, 1024);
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

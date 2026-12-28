package com.clorabase.clorine;

import com.clorabase.clorine.codecs.ModelFactory;
import com.clorabase.clorine.codecs.PayloadCodec;
import com.clorabase.clorine.codecs.StandaloneCodec;
import com.github.benmanes.caffeine.cache.Caffeine;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Locale;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Custom throughput harness for memory/disk POJO workloads, asynchronous queued reads,
 * standalone namespace mutation workloads, and an optional Caffeine comparison.
 *
 * <p>Caffeine is a test-scoped benchmark dependency; it is not a Clorine runtime dependency.
 * Compile this class with {@code src/main/java} and the test dependencies on the classpath,
 * then run, for example:
 *
 * <pre>
 * java com.clorabase.clorine.PerformanceTest --threads=1,4,8 --trials=5 --warmup=true --operations=100000
 * java com.clorabase.clorine.PerformanceTest --workloads=memory_read,memory_read_typed,caffeine_memory_read --memoryCapacityKb=8192 --occupancyPercent=45 --threads=1,4
 * java com.clorabase.clorine.PerformanceTest --workloads=memory_read,memory_read_typed,caffeine_memory_read --memoryCapacityKb=65536 --occupancyPercent=90 --threads=1,4
 * java com.clorabase.clorine.PerformanceTest --workloads=memory_read,disk_read,mix,disk_write --threads=1,4,8
 * java com.clorabase.clorine.PerformanceTest --workloads=async_same_key,async_distinct_key --threads=1,4 --trials=7
 * java com.clorabase.clorine.PerformanceTest --workloads=standalone_memory_churn,standalone_disk_churn,standalone_nested_memory_churn,standalone_nested_disk_churn --threads=1,4 --trials=7 --operations=2500
 * java com.clorabase.clorine.PerformanceTest --workloads=standalone_snapshot_read_mix,standalone_patch_read_mix --threads=1,4 --trials=7 --operations=1000
 * java com.clorabase.clorine.PerformanceTest --workloads=delete_read_mix --threads=1,4 --trials=7 --operations=500
 * java com.clorabase.clorine.PerformanceTest --workloads=mix --mixDiskCapacityKb=1024 --threads=1,4
 * java com.clorabase.clorine.PerformanceTest --workloads=mix --mixL1CapacityKb=1 --threads=1,4
 * java com.clorabase.clorine.PerformanceTest --workloads=mix --mixMemoryCapacityKb=65536 --mixKeyCount=131072 --threads=1,4
 * </pre>
 *
 * <p>The standalone churn workloads cover scalar and nested-map values in both memory-only and
 * persistent caches. Disk and other fixed fixtures rotate across 2,048 keys; memory-read working
 * sets are sized from the configured capacity and occupancy. The mixed workload can use a larger
 * power-of-two population for eviction stress. {@code --threads} accepts one count or a
 * comma-separated list. {@code --operations} is the number of operations performed by
 * each worker in each trial. {@code --mixDiskCapacityKb} can constrain only the mixed
 * workload's disk tier to measure disk eviction; {@code --mixMemoryCapacityKb} selects a
 * memory-only tier for L1 eviction tests, and {@code --mixKeyCount} increases the mixed
 * workload population (all three options default to the standard fixture). The memory-read
 * comparison uses {@code --memoryCapacityKb} and {@code --occupancyPercent} to size one identical
 * working set for Clorine and Caffeine. Its lookups are all resident hits. The current Clorine
 * public API has no distinct {@code getIfResident} method, so {@code memory_read_typed} measures
 * its existing homogeneous typed-view hit path separately. Thread creation
 * and readiness synchronization are outside the measured interval. Disk
 * writes include a flush barrier for every operation. The asynchronous queued-read workloads
 * submit requests in bursts of 16 before joining them; same-key mode fans each burst into one key,
 * while distinct-key mode distributes requests across the disk fixture. Standalone churn workloads
 * update an existing 1,024-key namespace without flushing each operation, so they measure map
 * mutation, snapshot coalescing, and bounded queue submission independently of initial population.
 * The standalone snapshot/read and patch/read mixed workloads run one standalone writer alongside
 * concurrent POJO L2 readers to expose unnecessary global disk-barrier contention. Operations count
 * requests, not bursts. The delete/read workload assigns one worker to delete distinct
 * persisted keys while the remaining workers perform L2 reads against a disjoint key set;
 * each trial restores both sets before measurement.
 */
public final class PerformanceTest {
    private static final int DEFAULT_TRIALS = 3;
    private static final boolean DEFAULT_WARMUP = true;
    private static final int DEFAULT_OPERATIONS = 10000;
    private static final int DEFAULT_THREADS = 1;

    private static final int KEY_COUNT = 2048;
    private static final int KEY_STRIDE = 97;
    private static final int WORKER_KEY_OFFSET = 251;
    private static final long MEMORY_CAPACITY_KB = 64L * 1024L;
    private static final long DEFAULT_BENCHMARK_MEMORY_CAPACITY_KB = 8192L;
    private static final int DEFAULT_BENCHMARK_OCCUPANCY_PERCENT = 25;
    private static final long DISK_CAPACITY_KB = 512L * 1024L;
    private static final int MAX_PENDING_OPERATIONS = 4096;
    private static final int STANDALONE_MAX_PENDING_OPERATIONS = 16384;
    private static final int MIX_FIXTURE_FLUSH_INTERVAL = MAX_PENDING_OPERATIONS / 2;
    private static final int MAX_MUTATIONS_BEFORE_FLUSH = 8;
    /** Number of queued async L2 requests submitted before their results are joined. */
    private static final int ASYNC_READ_BURST_SIZE = 16;
    private static final int PAYLOAD_BYTES = 1024;
    private static final long DEFAULT_MIX_DISK_CAPACITY_KB = DISK_CAPACITY_KB;
    private static final long DEFAULT_MIX_L1_CAPACITY_KB = 128L * 1024L;

    private static volatile int blackhole;

    private PerformanceTest() {
    }

    public static void main(String[] args) {
        try {
            Parameters parameters = Parameters.parse(args);
            run(parameters);
        } catch (Throwable failure) {
            String message = failure.getMessage();
            if (message == null || message.length() == 0) {
                message = failure.getClass().getName();
            }
            System.out.println("{\"benchmark\":\"Clorine.PerformanceTest\","
                    + "\"status\":\"error\",\"error\":\""
                    + jsonEscape(message) + "\"}");
            System.exit(2);
        }
    }

    private static void run(Parameters parameters) throws Exception {
        BenchmarkState state = new BenchmarkState();
        String report;
        try {
            List<Workload> workloads = selectWorkloads(createWorkloads(), parameters.workloads);
            state.setup(workloads, parameters.mixDiskCapacityKb, parameters.mixMemoryCapacityKb,
                    parameters.mixL1CapacityKb, parameters.mixKeyCount, parameters.memoryCapacityKb,
                    parameters.occupancyPercent);
            List<WorkloadResult> results = new ArrayList<WorkloadResult>();

            for (int threadCount : parameters.threads) {
                // Keep the same worker threads across warmup and every trial for this thread
                // count. This preserves warmed ThreadLocal scratch buffers and lock bookkeeping.
                ExecutorService executor = Executors.newFixedThreadPool(threadCount);
                try {
                    if (parameters.warmup) {
                        for (Workload workload : workloads) {
                            state.resetMixFixture(workload.name);
                            executeUnmeasured(workload, state, parameters.operations, threadCount, executor);
                            state.finishWorkload(workload.name);
                        }
                    }

                    List<WorkloadResult> threadResults = new ArrayList<WorkloadResult>();
                    for (Workload workload : workloads) {
                        threadResults.add(new WorkloadResult(workload.displayName, threadCount, parameters.trials));
                    }

                    // Rotate workload order between trials to reduce fixed-order thermal/cache bias.
                    for (int trial = 0; trial < parameters.trials; trial++) {
                        for (int offset = 0; offset < workloads.size(); offset++) {
                            int workloadIndex = (trial + offset) % workloads.size();
                            Workload workload = workloads.get(workloadIndex);
                            state.resetMixFixture(workload.name);
                            double throughput = measure(workload, state, parameters.operations,
                                    threadCount, executor);
                            state.finishWorkload(workload.name);
                            threadResults.get(workloadIndex).add(throughput);
                        }
                    }
                    results.addAll(threadResults);
                } finally {
                    shutdownExecutor(executor);
                }
            }

            report = formatResults(parameters, results, state.memoryReadKeys == null ? 0 : state.memoryReadKeys.length,
                    state.memoryRecordWeight);
        } finally {
            state.close();
        }
        // Emit success only after cache shutdown and temporary-directory cleanup also succeed.
        System.out.println(report);
    }

    private static List<Workload> createWorkloads() {
        List<Workload> workloads = new ArrayList<Workload>(19);

        workloads.add(new Workload("memory_read", "Memory read") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 0;
                String[] keys = state.memoryReadKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int i = 0; i < operations; i++) {
                    String key = keys[keyIndex];
                    keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                    BenchmarkRecord value = state.memoryCache.get(key, BenchmarkRecord.class);
                    if (value == null) {
                        throw new IllegalStateException("Memory read fixture returned null for key: " + key);
                    }
                    accumulator = 31 * accumulator + System.identityHashCode(value);
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("memory_read_typed", "Memory read (TypedCache)") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 0;
                String[] keys = state.memoryReadKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int i = 0; i < operations; i++) {
                    String key = keys[keyIndex];
                    keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                    BenchmarkRecord value = state.typedMemoryCache.get(key);
                    if (value == null) {
                        throw new IllegalStateException("Typed memory read fixture returned null for key: " + key);
                    }
                    accumulator = 31 * accumulator + System.identityHashCode(value);
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("caffeine_memory_read", "Caffeine memory read (getIfPresent)") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 0;
                String[] keys = state.memoryReadKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int i = 0; i < operations; i++) {
                    String key = keys[keyIndex];
                    keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                    BenchmarkRecord value = state.caffeineMemoryCache.getIfPresent(key);
                    if (value == null) {
                        throw new IllegalStateException("Caffeine memory read fixture returned null for key: " + key);
                    }
                    accumulator = 31 * accumulator + System.identityHashCode(value);
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("disk_read", "Disk read") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 0;
                String[] keys = state.diskReadKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int i = 0; i < operations; i++) {
                    String key = keys[keyIndex];
                    keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                    BenchmarkRecord value = state.diskReadCache.get(key, BenchmarkRecord.class);
                    if (value == null) {
                        throw new IllegalStateException("Disk read fixture returned null for key: " + key);
                    }
                    accumulator = 31 * accumulator + System.identityHashCode(value);
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("delete_read_mix", "POJO deletes + unrelated L2 reads") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 0;
                for (int i = 0; i < operations; i++) {
                    if (workerIndex == 0) {
                        // Worker zero deletes distinct persisted keys. Other workers read a
                        // disjoint key set, exposing whether deletion blocks unrelated L2 I/O.
                        state.deleteReadCache.remove(state.deleteMutationKeys[i]);
                    } else {
                        String key = keyAt(state.deleteReadKeys, workerIndex, i, state.deleteReadKeys.length - 1);
                        BenchmarkRecord value = state.deleteReadCache.get(key, BenchmarkRecord.class);
                        if (value == null) {
                            throw new IllegalStateException("Delete/read fixture returned null: " + key);
                        }
                        accumulator = 31 * accumulator + System.identityHashCode(value);
                    }
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("empty_disk_miss", "Empty persistent-cache miss") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 1;
                String[] keys = state.emptyMissKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int i = 0; i < operations; i++) {
                    String key = keys[keyIndex];
                    keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                    if (state.emptyDiskCache.get(key, BenchmarkRecord.class) != null) {
                        throw new IllegalStateException("Empty-cache miss fixture unexpectedly found a value");
                    }
                    accumulator = 31 * accumulator + key.hashCode();
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("empty_standalone_miss", "Empty persistent-cache standalone miss") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 1;
                String[] keys = state.emptyMissKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int i = 0; i < operations; i++) {
                    String key = keys[keyIndex];
                    keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                    if (state.emptyDiskCache.get(key, String.class) != null) {
                        throw new IllegalStateException("Empty standalone-miss fixture unexpectedly found a value");
                    }
                    accumulator = 31 * accumulator + key.hashCode();
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("empty_disk_async_miss", "Empty persistent-cache async miss") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                int accumulator = 1;
                String[] keys = state.emptyMissKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int i = 0; i < operations; i++) {
                    String key = keys[keyIndex];
                    keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                    if (state.emptyDiskCache.getAsync(key, BenchmarkRecord.class).get() != null) {
                        throw new IllegalStateException("Empty-cache async miss fixture unexpectedly found a value");
                    }
                    accumulator = 31 * accumulator + key.hashCode();
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("empty_disk_remove", "Empty persistent-cache remove miss") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                String[] keys = state.emptyMissKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int i = 0; i < operations; i++) {
                    state.emptyDiskCache.remove(keys[keyIndex]);
                    keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                }
                return Integer.valueOf(operations);
            }
        });

        workloads.add(new Workload("async_same_key", "Async queued read (same key)") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                int accumulator = 0;
                String key = state.diskReadKeys[0];
                for (int base = 0; base < operations; base += ASYNC_READ_BURST_SIZE) {
                    int count = Math.min(ASYNC_READ_BURST_SIZE, operations - base);
                    List<Future<BenchmarkRecord>> reads = new ArrayList<Future<BenchmarkRecord>>(count);
                    for (int i = 0; i < count; i++) {
                        reads.add(state.diskReadCache.getAsync(key, BenchmarkRecord.class));
                    }
                    for (Future<BenchmarkRecord> read : reads) {
                        BenchmarkRecord value = read.get();
                        if (value == null) throw new IllegalStateException("Async same-key fixture returned null");
                        accumulator = 31 * accumulator + System.identityHashCode(value);
                    }
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("async_distinct_key", "Async queued read (distinct keys)") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                int accumulator = 0;
                String[] keys = state.diskReadKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int base = 0; base < operations; base += ASYNC_READ_BURST_SIZE) {
                    int count = Math.min(ASYNC_READ_BURST_SIZE, operations - base);
                    List<Future<BenchmarkRecord>> reads = new ArrayList<Future<BenchmarkRecord>>(count);
                    for (int i = 0; i < count; i++) {
                        String key = keys[keyIndex];
                        keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                        reads.add(state.diskReadCache.getAsync(key, BenchmarkRecord.class));
                    }
                    for (Future<BenchmarkRecord> read : reads) {
                        BenchmarkRecord value = read.get();
                        if (value == null) throw new IllegalStateException("Async distinct-key fixture returned null");
                        accumulator = 31 * accumulator + System.identityHashCode(value);
                    }
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("mix", "Mix 75R/25W") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                SplittableRandom random = new SplittableRandom(12345L + workerIndex);
                int accumulator = 0;
                int pendingMutations = 0;
                for (int i = 0; i < operations; i++) {
                    String key = keyAt(state.mixKeys, workerIndex, i, state.mixKeyMask);
                    int choice = random.nextInt(100);
                    if (choice < 75) {
                        BenchmarkRecord value = state.mixCache.get(key, BenchmarkRecord.class);
                        accumulator = 31 * accumulator + System.identityHashCode(value);
                    } else {
                        state.mixCache.put(key, state.record);
                        if (++pendingMutations >= MAX_MUTATIONS_BEFORE_FLUSH) {
                            state.mixCache.flushAsync().get();
                            pendingMutations = 0;
                        }
                    }
                }
                if (pendingMutations != 0) state.mixCache.flushAsync().get();
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("disk_write", "Disk write") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                String[] keys = state.diskWriteKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int i = 0; i < operations; i++) {
                    state.diskWriteCache.put(keys[keyIndex], state.record);
                    keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                    state.diskWriteCache.flushAsync().get();
                }
                return state.record;
            }
        });

        workloads.add(new Workload("pojo_same_key_write_churn", "POJO same-key queued write churn") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                for (int i = 0; i < operations; i++) {
                    state.pojoSameKeyWriteCache.put("pojo-same-key", state.record);
                }
                return state.record;
            }
        });

        workloads.add(new Workload("standalone_memory_churn", "Standalone memory-only updates") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                for (int i = 0; i < operations; i++) {
                    state.standaloneMemoryCache.put(
                            keyAt(state.standaloneKeys, workerIndex, i, state.standaloneKeyMask),
                            state.standaloneValue);
                }
                return state.standaloneValue;
            }
        });

        workloads.add(new Workload("standalone_disk_churn", "Standalone persistent updates") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                for (int i = 0; i < operations; i++) {
                    state.standaloneDiskCache.put(
                            keyAt(state.standaloneKeys, workerIndex, i, state.standaloneKeyMask),
                            state.standaloneValue);
                }
                return state.standaloneValue;
            }
        });

        workloads.add(new Workload("standalone_nested_memory_churn", "Standalone nested-map memory updates") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                for (int i = 0; i < operations; i++) {
                    state.standaloneNestedMemoryCache.put(
                            keyAt(state.standaloneKeys, workerIndex, i, state.standaloneKeyMask),
                            state.standaloneNestedValue);
                }
                return state.standaloneNestedValue;
            }
        });

        workloads.add(new Workload("standalone_nested_disk_churn", "Standalone nested-map persistent updates") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                for (int i = 0; i < operations; i++) {
                    state.standaloneNestedDiskCache.put(
                            keyAt(state.standaloneKeys, workerIndex, i, state.standaloneKeyMask),
                            state.standaloneNestedValue);
                }
                return state.standaloneNestedValue;
            }
        });

        workloads.add(new Workload("standalone_decode", "Standalone indexed snapshot decode") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                long checksum = workerIndex;
                for (int i = 0; i < operations; i++) {
                    StandaloneCodec.DecodedSnapshot snapshot =
                            StandaloneCodec.decodeIndexedMap(state.standaloneDecodePayload);
                    Map<String, Object> decoded = snapshot.values;
                    checksum = 31L * checksum + decoded.size();
                    checksum = 31L * checksum + snapshot.valueRanges.size();
                    checksum = 31L * checksum + ((String) decoded.get("ascii-0")).length();
                    checksum = 31L * checksum + ((String) decoded.get("unicode-0")).length();
                    checksum = 31L * checksum + ((String[]) decoded.get("samples"))[i & 3].length();
                }
                return Long.valueOf(checksum);
            }
        });

        workloads.add(new Workload("standalone_snapshot_read_mix", "Standalone full snapshots + L2 reads") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                int accumulator = 0;
                String[] keys = state.standaloneSnapshotReadKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int i = 0; i < operations; i++) {
                    String key = keys[keyIndex];
                    keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                    if (workerIndex == 0 && (i & 3) == 3) {
                        state.standaloneSnapshotReadCache.put("snapshot-mutator",
                                ((i >>> 2) & 1) == 0 ? "value-a" : "value-b");
                        state.standaloneSnapshotReadCache.flushAsync().get();
                    } else {
                        BenchmarkRecord value = state.standaloneSnapshotReadCache.get(key, BenchmarkRecord.class);
                        if (value == null) {
                            throw new IllegalStateException("Standalone snapshot/read fixture returned null: " + key);
                        }
                        accumulator = 31 * accumulator + System.identityHashCode(value);
                    }
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("standalone_patch_read_mix", "Standalone in-place patches + L2 reads") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                int accumulator = 0;
                String[] keys = state.standalonePatchReadKeys;
                int keyCount = keys.length;
                int keyStep = KEY_STRIDE % keyCount;
                int keyMask = keyMaskOrMinusOne(keyCount);
                int keyIndex = initialKeyIndex(keyCount, workerIndex);
                for (int i = 0; i < operations; i++) {
                    String key = keys[keyIndex];
                    keyIndex = advanceKeyIndex(keyIndex, keyCount, keyStep, keyMask);
                    if (workerIndex == 0 && (i & 3) == 3) {
                        state.standalonePatchReadCache.put("patch-mutator",
                                ((i >>> 2) & 1) == 0
                                        ? state.standalonePatchValueA : state.standalonePatchValueB);
                        state.standalonePatchReadCache.flushAsync().get();
                    } else {
                        BenchmarkRecord value = state.standalonePatchReadCache.get(key, BenchmarkRecord.class);
                        if (value == null) {
                            throw new IllegalStateException("Standalone patch/read fixture returned null: " + key);
                        }
                        accumulator = 31 * accumulator + System.identityHashCode(value);
                    }
                }
                return Integer.valueOf(accumulator);
            }
        });

        return workloads;
    }

    private static List<Workload> selectWorkloads(List<Workload> available, String[] requestedNames) {
        if (requestedNames == null) {
            return available;
        }
        Set<String> requested = new HashSet<String>(Arrays.asList(requestedNames));
        List<Workload> selected = new ArrayList<Workload>(requested.size());
        for (Workload workload : available) {
            if (requested.remove(workload.name)) {
                selected.add(workload);
            }
        }
        if (!requested.isEmpty()) {
            throw new IllegalArgumentException("Unknown workload(s): " + requested);
        }
        if (selected.isEmpty()) {
            throw new IllegalArgumentException("At least one workload must be selected");
        }
        return selected;
    }

    private static int initialKeyIndex(int keyCount, int workerIndex) {
        if (keyCount <= 0) {
            throw new IllegalArgumentException("Benchmark key set must not be empty");
        }
        return Math.floorMod(workerIndex * WORKER_KEY_OFFSET, keyCount);
    }

    private static int keyMaskOrMinusOne(int keyCount) {
        return (keyCount & (keyCount - 1)) == 0 ? keyCount - 1 : -1;
    }

    private static int advanceKeyIndex(int keyIndex, int keyCount, int keyStep, int keyMask) {
        if (keyMask >= 0) {
            return (keyIndex + KEY_STRIDE) & keyMask;
        }
        keyIndex += keyStep;
        if (keyIndex >= keyCount) {
            keyIndex -= keyCount;
        }
        return keyIndex;
    }

    private static String keyAt(String[] keys, int workerIndex, int operationIndex, int keyMask) {
        int index = (workerIndex * WORKER_KEY_OFFSET + operationIndex * KEY_STRIDE) & keyMask;
        return keys[index];
    }

    private static void executeUnmeasured(Workload workload, BenchmarkState state,
                                          int operationsPerWorker, int threadCount,
                                          ExecutorService executor) throws Exception {
        consume(runWorkers(workload, state, operationsPerWorker, threadCount, executor));
    }

    private static double measure(Workload workload, BenchmarkState state,
                                  int operationsPerWorker, int threadCount,
                                  ExecutorService executor) throws Exception {
        CountDownLatch ready = new CountDownLatch(threadCount);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Object>> futures = new ArrayList<Future<Object>>(threadCount);
        try {
            for (int worker = 0; worker < threadCount; worker++) {
                final int workerIndex = worker;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await();
                    return workload.execute(state, operationsPerWorker, workerIndex);
                }));
            }

            if (!ready.await(30L, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Benchmark workers did not become ready in time");
            }
            long startNanos = System.nanoTime();
            start.countDown();
            for (Future<Object> future : futures) {
                consume(future.get());
            }
            long elapsedNanos = System.nanoTime() - startNanos;
            if (elapsedNanos <= 0L) {
                throw new IllegalStateException("The system timer returned a non-positive duration");
            }
            long totalOperations = (long) operationsPerWorker * (long) threadCount;
            return ((double) totalOperations * 1000000000.0d) / (double) elapsedNanos;
        } finally {
            start.countDown();
        }
    }

    private static Object runWorkers(Workload workload, BenchmarkState state,
                                     int operationsPerWorker, int threadCount,
                                     ExecutorService executor) throws Exception {
        CountDownLatch ready = new CountDownLatch(threadCount);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Object>> futures = new ArrayList<Future<Object>>(threadCount);
        List<Object> results = new ArrayList<Object>(threadCount);
        try {
            for (int worker = 0; worker < threadCount; worker++) {
                final int workerIndex = worker;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await();
                    return workload.execute(state, operationsPerWorker, workerIndex);
                }));
            }
            if (!ready.await(30L, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Benchmark workers did not become ready in time");
            }
            start.countDown();
            for (Future<Object> future : futures) {
                results.add(future.get());
            }
            return results;
        } finally {
            start.countDown();
        }
    }

    private static void shutdownExecutor(ExecutorService executor) throws InterruptedException {
        executor.shutdown();
        if (!executor.awaitTermination(30L, TimeUnit.SECONDS)) {
            executor.shutdownNow();
            if (!executor.awaitTermination(30L, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Benchmark workers did not terminate");
            }
        }
    }

    private static void consume(Object result) {
        if (result instanceof List<?>) {
            for (Object value : (List<?>) result) {
                consume(value);
            }
            return;
        }
        if (result == null) {
            throw new IllegalStateException("Benchmark workload returned no cached value");
        }
        blackhole ^= result.hashCode();
    }

    private static String formatResults(Parameters parameters, List<WorkloadResult> results,
                                        int memoryEntryCount, int memoryRecordWeight) {
        StringBuilder json = new StringBuilder(2048);
        json.append('{');
        json.append("\"benchmark\":\"Clorine.PerformanceTest\",");
        json.append("\"status\":\"ok\",");
        json.append("\"unit\":\"operations/second\",");
        json.append("\"execution\":{\"thread_counts\":[");
        for (int i = 0; i < parameters.threads.length; i++) {
            if (i != 0) json.append(',');
            json.append(parameters.threads[i]);
        }
        json.append("],\"workloads\":").append(results.size()).append(',');
        json.append("\"key_count\":").append(parameters.mixKeyCount).append("},");
        json.append("\"parameters\":{");
        json.append("\"trials\":").append(parameters.trials).append(',');
        json.append("\"warmup\":").append(parameters.warmup).append(',');
        json.append("\"operations_per_thread\":").append(parameters.operations).append(',');
        json.append("\"mix_disk_capacity_kb\":").append(parameters.mixDiskCapacityKb).append(',');
        json.append("\"mix_memory_capacity_kb\":").append(parameters.mixMemoryCapacityKb).append(',');
        json.append("\"mix_l1_capacity_kb\":").append(parameters.mixL1CapacityKb).append(',');
        json.append("\"mix_key_count\":").append(parameters.mixKeyCount).append(',');
        json.append("\"memory_capacity_kb\":").append(parameters.memoryCapacityKb).append(',');
        json.append("\"occupancy_percent\":").append(parameters.occupancyPercent).append(',');
        json.append("\"memory_entry_count\":").append(memoryEntryCount).append(',');
        json.append("\"memory_record_weight_bytes\":").append(memoryRecordWeight).append(',');
        json.append("\"memory_working_set_weight_bytes\":")
                .append((long) memoryEntryCount * (long) memoryRecordWeight).append(',');
        json.append("\"async_read_burst_size\":").append(ASYNC_READ_BURST_SIZE);
        json.append("},\"results\":[");

        for (int i = 0; i < results.size(); i++) {
            if (i != 0) json.append(',');
            results.get(i).appendJson(json, parameters.operations);
        }
        json.append("]}");
        return json.toString();
    }

    private static String jsonEscape(String value) {
        StringBuilder escaped = new StringBuilder(value.length() + 16);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"': escaped.append("\\\""); break;
                case '\\': escaped.append("\\\\"); break;
                case '\b': escaped.append("\\b"); break;
                case '\f': escaped.append("\\f"); break;
                case '\n': escaped.append("\\n"); break;
                case '\r': escaped.append("\\r"); break;
                case '\t': escaped.append("\\t"); break;
                default:
                    if (c < 0x20) {
                        escaped.append(String.format(Locale.ROOT, "\\u%04x", Integer.valueOf(c)));
                    } else {
                        escaped.append(c);
                    }
            }
        }
        return escaped.toString();
    }

    private static final class Parameters {
        final int trials;
        final boolean warmup;
        final int operations;
        final int[] threads;
        final String[] workloads;
        final long mixDiskCapacityKb;
        final long mixMemoryCapacityKb;
        final long mixL1CapacityKb;
        final int mixKeyCount;
        final long memoryCapacityKb;
        final int occupancyPercent;

        Parameters(int trials, boolean warmup, int operations, int[] threads,
                   String[] workloads, long mixDiskCapacityKb, long mixMemoryCapacityKb,
                   long mixL1CapacityKb, int mixKeyCount, long memoryCapacityKb,
                   int occupancyPercent) {
            this.trials = trials;
            this.warmup = warmup;
            this.operations = operations;
            this.threads = threads;
            this.workloads = workloads;
            this.mixDiskCapacityKb = mixDiskCapacityKb;
            this.mixMemoryCapacityKb = mixMemoryCapacityKb;
            this.mixL1CapacityKb = mixL1CapacityKb;
            this.mixKeyCount = mixKeyCount;
            this.memoryCapacityKb = memoryCapacityKb;
            this.occupancyPercent = occupancyPercent;
        }

        static Parameters parse(String[] args) {
            int trials = DEFAULT_TRIALS;
            boolean warmup = DEFAULT_WARMUP;
            int operations = DEFAULT_OPERATIONS;
            int[] threads = new int[] { DEFAULT_THREADS };
            String[] workloads = null;
            long mixDiskCapacityKb = DEFAULT_MIX_DISK_CAPACITY_KB;
            long mixMemoryCapacityKb = 0L;
            long mixL1CapacityKb = DEFAULT_MIX_L1_CAPACITY_KB;
            int mixKeyCount = KEY_COUNT;
            long memoryCapacityKb = DEFAULT_BENCHMARK_MEMORY_CAPACITY_KB;
            int occupancyPercent = DEFAULT_BENCHMARK_OCCUPANCY_PERCENT;
            boolean workloadsSet = false;
            boolean trialsSet = false;
            boolean warmupSet = false;
            boolean operationsSet = false;
            boolean threadsSet = false;
            boolean mixDiskCapacitySet = false;
            boolean mixMemoryCapacitySet = false;
            boolean mixL1CapacitySet = false;
            boolean mixKeyCountSet = false;
            boolean memoryCapacitySet = false;
            boolean occupancySet = false;

            for (int i = 0; i < args.length; i++) {
                String argument = args[i];
                int equals = argument.indexOf('=');
                String name;
                String value;
                if (equals >= 0) {
                    name = stripOptionPrefix(argument.substring(0, equals));
                    value = argument.substring(equals + 1);
                } else {
                    name = stripOptionPrefix(argument);
                    if (i + 1 >= args.length) {
                        throw new IllegalArgumentException("Missing value for " + argument);
                    }
                    value = args[++i];
                }

                if ("trials".equals(name)) {
                    if (trialsSet) throw new IllegalArgumentException("Duplicate parameter: trials");
                    trials = parsePositiveInt("trials", value);
                    trialsSet = true;
                } else if ("warmup".equals(name)) {
                    if (warmupSet) throw new IllegalArgumentException("Duplicate parameter: warmup");
                    if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
                        throw new IllegalArgumentException("warmup must be true or false");
                    }
                    warmup = Boolean.parseBoolean(value);
                    warmupSet = true;
                } else if ("operations".equals(name)) {
                    if (operationsSet) throw new IllegalArgumentException("Duplicate parameter: operations");
                    operations = parsePositiveInt("operations", value);
                    operationsSet = true;
                } else if ("threads".equals(name)) {
                    if (threadsSet) throw new IllegalArgumentException("Duplicate parameter: threads");
                    threads = parseThreads(value);
                    threadsSet = true;
                } else if ("workloads".equals(name)) {
                    if (workloadsSet) throw new IllegalArgumentException("Duplicate parameter: workloads");
                    workloads = parseWorkloads(value);
                    workloadsSet = true;
                } else if ("mixDiskCapacityKb".equalsIgnoreCase(name)) {
                    if (mixDiskCapacitySet) throw new IllegalArgumentException("Duplicate parameter: mixDiskCapacityKb");
                    mixDiskCapacityKb = parsePositiveLong("mixDiskCapacityKb", value);
                    mixDiskCapacitySet = true;
                    if (mixDiskCapacityKb < 2L) {
                        throw new IllegalArgumentException("mixDiskCapacityKb must be at least 2 KB for the 1 KiB payload");
                    }
                    if (mixDiskCapacityKb > Long.MAX_VALUE / 1024L) {
                        throw new IllegalArgumentException("mixDiskCapacityKb is too large");
                    }
                } else if ("mixMemoryCapacityKb".equalsIgnoreCase(name)) {
                    if (mixMemoryCapacitySet) throw new IllegalArgumentException("Duplicate parameter: mixMemoryCapacityKb");
                    mixMemoryCapacityKb = parsePositiveLong("mixMemoryCapacityKb", value);
                    mixMemoryCapacitySet = true;
                    if (mixMemoryCapacityKb < 2L) {
                        throw new IllegalArgumentException("mixMemoryCapacityKb must be at least 2 KB for the 1 KiB payload");
                    }
                    if (mixMemoryCapacityKb > Long.MAX_VALUE / 1024L) {
                        throw new IllegalArgumentException("mixMemoryCapacityKb is too large");
                    }
                } else if ("mixL1CapacityKb".equalsIgnoreCase(name)) {
                    if (mixL1CapacitySet) throw new IllegalArgumentException("Duplicate parameter: mixL1CapacityKb");
                    mixL1CapacityKb = parsePositiveLong("mixL1CapacityKb", value);
                    mixL1CapacitySet = true;
                    if (mixL1CapacityKb > Long.MAX_VALUE / 1024L) {
                        throw new IllegalArgumentException("mixL1CapacityKb is too large");
                    }
                } else if ("mixKeyCount".equalsIgnoreCase(name)) {
                    if (mixKeyCountSet) throw new IllegalArgumentException("Duplicate parameter: mixKeyCount");
                    mixKeyCount = parsePositiveInt("mixKeyCount", value);
                    mixKeyCountSet = true;
                    if (mixKeyCount < KEY_COUNT || mixKeyCount > (1 << 20)
                            || (mixKeyCount & (mixKeyCount - 1)) != 0) {
                        throw new IllegalArgumentException("mixKeyCount must be a power of two between "
                                + KEY_COUNT + " and 1048576");
                    }
                } else if ("memoryCapacityKb".equalsIgnoreCase(name)) {
                    if (memoryCapacitySet) throw new IllegalArgumentException("Duplicate parameter: memoryCapacityKb");
                    memoryCapacityKb = parsePositiveLong("memoryCapacityKb", value);
                    memoryCapacitySet = true;
                    if (memoryCapacityKb > Long.MAX_VALUE / 1024L) {
                        throw new IllegalArgumentException("memoryCapacityKb is too large");
                    }
                } else if ("occupancyPercent".equalsIgnoreCase(name)) {
                    if (occupancySet) throw new IllegalArgumentException("Duplicate parameter: occupancyPercent");
                    occupancyPercent = parsePositiveInt("occupancyPercent", value);
                    occupancySet = true;
                    if (occupancyPercent > 100) {
                        throw new IllegalArgumentException("occupancyPercent must be between 1 and 100");
                    }
                } else {
                    throw new IllegalArgumentException("Unknown parameter: " + name);
                }
            }
            if (mixDiskCapacitySet && mixMemoryCapacitySet) {
                throw new IllegalArgumentException("mixDiskCapacityKb and mixMemoryCapacityKb cannot be combined");
            }
            if (mixMemoryCapacitySet && mixL1CapacitySet) {
                throw new IllegalArgumentException("mixMemoryCapacityKb and mixL1CapacityKb cannot be combined");
            }
            return new Parameters(trials, warmup, operations, threads, workloads,
                    mixDiskCapacityKb, mixMemoryCapacityKb, mixL1CapacityKb, mixKeyCount,
                    memoryCapacityKb, occupancyPercent);
        }

        private static String[] parseWorkloads(String value) {
            String[] parts = value.split(",", -1);
            if (parts.length == 0) throw new IllegalArgumentException("workloads must not be empty");
            Set<String> unique = new HashSet<String>();
            for (int i = 0; i < parts.length; i++) {
                parts[i] = parts[i].trim();
                if (parts[i].length() == 0) throw new IllegalArgumentException("workloads must not contain empty names");
                if (!unique.add(parts[i])) throw new IllegalArgumentException("Duplicate workload: " + parts[i]);
            }
            return parts;
        }

        private static int[] parseThreads(String value) {
            String[] parts = value.split(",", -1);
            if (parts.length == 0) throw new IllegalArgumentException("threads must not be empty");
            int[] parsed = new int[parts.length];
            for (int i = 0; i < parts.length; i++) {
                parsed[i] = parsePositiveInt("threads", parts[i].trim());
                if (parsed[i] > 256) {
                    throw new IllegalArgumentException("threads must not exceed 256");
                }
                for (int j = 0; j < i; j++) {
                    if (parsed[j] == parsed[i]) {
                        throw new IllegalArgumentException("Duplicate thread count: " + parsed[i]);
                    }
                }
            }
            return parsed;
        }

        private static String stripOptionPrefix(String name) {
            String result = name;
            while (result.startsWith("-")) result = result.substring(1);
            return result;
        }

        private static int parsePositiveInt(String name, String value) {
            try {
                int parsed = Integer.parseInt(value);
                if (parsed <= 0) throw new IllegalArgumentException(name + " must be greater than zero");
                return parsed;
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(name + " must be a positive integer");
            }
        }

        private static long parsePositiveLong(String name, String value) {
            try {
                long parsed = Long.parseLong(value);
                if (parsed <= 0L) throw new IllegalArgumentException(name + " must be greater than zero");
                return parsed;
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(name + " must be a positive integer");
            }
        }
    }

    private abstract static class Workload {
        final String name;
        final String displayName;

        Workload(String name, String displayName) {
            this.name = name;
            this.displayName = displayName;
        }

        abstract Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception;
    }

    private static final class WorkloadResult {
        final String name;
        final int threads;
        final double[] throughputs;
        int count;

        WorkloadResult(String name, int threads, int trials) {
            this.name = name;
            this.threads = threads;
            this.throughputs = new double[trials];
        }

        void add(double throughput) { throughputs[count++] = throughput; }

        void appendJson(StringBuilder json, int operationsPerThread) {
            double[] sorted = throughputs.clone();
            Arrays.sort(sorted);
            double sum = 0.0d;
            for (double throughput : throughputs) sum += throughput;
            double mean = sum / throughputs.length;
            int middle = sorted.length / 2;
            double median = (sorted.length & 1) == 0
                    ? (sorted[middle - 1] + sorted[middle]) / 2.0d
                    : sorted[middle];

            json.append('{');
            json.append("\"workload\":\"").append(name).append("\",");
            json.append("\"threads\":").append(threads).append(',');
            json.append("\"operations_per_thread\":").append(operationsPerThread).append(',');
            json.append("\"total_operations_per_trial\":")
                    .append((long) operationsPerThread * (long) threads).append(',');
            json.append("\"trial_throughput_ops_per_second\":[");
            for (int i = 0; i < throughputs.length; i++) {
                if (i != 0) json.append(',');
                json.append(Double.toString(throughputs[i]));
            }
            json.append("],\"mean_ops_per_second\":").append(Double.toString(mean)).append(',');
            json.append("\"median_ops_per_second\":").append(Double.toString(median)).append(',');
            json.append("\"min_ops_per_second\":").append(Double.toString(sorted[0])).append(',');
            json.append("\"max_ops_per_second\":").append(Double.toString(sorted[sorted.length - 1]));
            json.append('}');
        }
    }

    private static final class BenchmarkState {
        Path root;
        Cache memoryCache;
        TypedCache<BenchmarkRecord> typedMemoryCache;
        com.github.benmanes.caffeine.cache.Cache<String, BenchmarkRecord> caffeineMemoryCache;
        Cache diskReadCache;
        Cache deleteReadCache;
        Cache diskWriteCache;
        Cache pojoSameKeyWriteCache;
        Cache emptyDiskCache;
        Cache mixCache;
        Cache standaloneMemoryCache;
        Cache standaloneDiskCache;
        Cache standaloneNestedMemoryCache;
        Cache standaloneNestedDiskCache;
        Cache standaloneSnapshotReadCache;
        Cache standalonePatchReadCache;
        BenchmarkRecord record;
        String standaloneValue;
        Object standaloneNestedValue;
        byte[] standaloneDecodePayload;
        String[] standaloneKeys;
        int standaloneKeyMask;
        String[] standaloneSnapshotReadKeys;
        String[] standalonePatchReadKeys;
        String standalonePatchValueA;
        String standalonePatchValueB;
        String[] memoryReadKeys;
        int memoryRecordWeight;
        String[] diskReadKeys;
        String[] deleteReadKeys;
        String[] deleteMutationKeys;
        String[] diskWriteKeys;
        String[] emptyMissKeys;
        String[] mixKeys;
        int mixKeyMask;
        boolean mixDiskBacked;

        void setup(List<Workload> workloads, long mixDiskCapacityKb,
                   long mixMemoryCapacityKb, long mixL1CapacityKb, int mixKeyCount,
                   long memoryCapacityKb, int occupancyPercent) throws Exception {
            Set<String> names = new HashSet<String>();
            for (Workload workload : workloads) names.add(workload.name);
            boolean needsMemoryRead = names.contains("memory_read") || names.contains("memory_read_typed");
            boolean needsCaffeineMemoryRead = names.contains("caffeine_memory_read");
            boolean needsDiskRead = names.contains("disk_read")
                    || names.contains("async_same_key") || names.contains("async_distinct_key");
            boolean needsDeleteReadMix = names.contains("delete_read_mix");
            boolean needsMix = names.contains("mix");
            boolean needsDiskWrite = names.contains("disk_write");
            boolean needsPojoSameKeyWriteChurn = names.contains("pojo_same_key_write_churn");
            boolean needsEmptyDisk = names.contains("empty_disk_miss")
                    || names.contains("empty_standalone_miss")
                    || names.contains("empty_disk_async_miss") || names.contains("empty_disk_remove");
            boolean needsStandaloneMemory = names.contains("standalone_memory_churn");
            boolean needsStandaloneDisk = names.contains("standalone_disk_churn");
            boolean needsStandaloneNestedMemory = names.contains("standalone_nested_memory_churn");
            boolean needsStandaloneNestedDisk = names.contains("standalone_nested_disk_churn");
            boolean needsStandaloneDecode = names.contains("standalone_decode");
            boolean needsStandaloneSnapshotReadMix = names.contains("standalone_snapshot_read_mix");
            boolean needsStandalonePatchReadMix = names.contains("standalone_patch_read_mix");

            root = Files.createTempDirectory("clorine-performance-");
            record = new BenchmarkRecord(42L, PAYLOAD_BYTES);
            if (needsStandaloneDecode) {
                Map<String, Object> decodeFixture = new java.util.LinkedHashMap<String, Object>();
                for (int i = 0; i < 96; i++) {
                    decodeFixture.put("ascii-" + i, repeat((char) ('a' + (i % 26)), 96));
                    decodeFixture.put("unicode-" + i,
                            repeat('x', 24) + "éЖ雪🌱𐐷" + repeat('y', 24));
                }
                decodeFixture.put("samples", new String[]{"alpha", "café", "🌍", ""});
                Map<String, Object> nested = new java.util.LinkedHashMap<String, Object>();
                nested.put("nested-ascii", repeat('n', 128));
                nested.put("nested-unicode", "日本語の文字列と絵文字 🧪");
                decodeFixture.put("nested", nested);
                standaloneDecodePayload = StandaloneCodec.encodeMap(decodeFixture);
            }
            if (needsStandaloneMemory || needsStandaloneDisk
                    || needsStandaloneNestedMemory || needsStandaloneNestedDisk) {
                standaloneKeys = createKeys("standalone-churn:", 1024);
                standaloneKeyMask = standaloneKeys.length - 1;
                standaloneValue = "standalone-value";
                Map<String, Object> nested = new java.util.LinkedHashMap<String, Object>();
                nested.put("title", "Clorine standalone benchmark — é雪🌱");
                nested.put("body", repeat('x', 512) + "é雪🌱" + repeat('y', 128));
                nested.put("labels", new String[]{"alpha", "beta", "gamma", "delta", null});
                Map<String, Object> metadata = new java.util.LinkedHashMap<String, Object>();
                metadata.put("sequence", new long[]{1L, 2L, 3L, 5L, 8L, 13L});
                metadata.put("enabled", new boolean[]{true, false, true, true});
                metadata.put("nullable", null);
                nested.put("metadata", metadata);
                standaloneNestedValue = nested;
            }
            if (needsStandaloneMemory) {
                standaloneMemoryCache = Clorine.createMemoryOnly(new CacheConfig(
                        MEMORY_CAPACITY_KB, DISK_CAPACITY_KB, STANDALONE_MAX_PENDING_OPERATIONS));
                for (String key : standaloneKeys) standaloneMemoryCache.put(key, standaloneValue);
            }
            if (needsStandaloneDisk) {
                Path standaloneDirectory = Files.createDirectory(root.resolve("standalone-churn"));
                standaloneDiskCache = Clorine.create(standaloneDirectory.toFile(), new CacheConfig(
                        1024L, DISK_CAPACITY_KB, STANDALONE_MAX_PENDING_OPERATIONS));
                for (String key : standaloneKeys) standaloneDiskCache.put(key, standaloneValue);
                standaloneDiskCache.flushAsync().get();
            }
            if (needsStandaloneNestedMemory) {
                standaloneNestedMemoryCache = Clorine.createMemoryOnly(new CacheConfig(
                        MEMORY_CAPACITY_KB, DISK_CAPACITY_KB, STANDALONE_MAX_PENDING_OPERATIONS));
                for (String key : standaloneKeys) standaloneNestedMemoryCache.put(key, standaloneNestedValue);
            }
            if (needsStandaloneNestedDisk) {
                Path standaloneDirectory = Files.createDirectory(root.resolve("standalone-nested-churn"));
                standaloneNestedDiskCache = Clorine.create(standaloneDirectory.toFile(), new CacheConfig(
                        1024L, DISK_CAPACITY_KB, STANDALONE_MAX_PENDING_OPERATIONS));
                for (String key : standaloneKeys) standaloneNestedDiskCache.put(key, standaloneNestedValue);
                standaloneNestedDiskCache.flushAsync().get();
            }
            if (needsStandaloneSnapshotReadMix) {
                standaloneSnapshotReadCache = createStandaloneReadCache(
                        "standalone-snapshot-read-mix", 8L, false);
                standaloneSnapshotReadKeys = createKeys("snapshot-read:");
                populateStandaloneReadPojoEntries(standaloneSnapshotReadCache, standaloneSnapshotReadKeys);
                standaloneSnapshotReadCache.put("snapshot-mutator", "value-a");
                standaloneSnapshotReadCache.flushAsync().get();
            }
            if (needsStandalonePatchReadMix) {
                standalonePatchReadCache = createStandaloneReadCache(
                        "standalone-patch-read-mix", 2048L, true);
                standalonePatchReadKeys = createKeys("patch-read:");
                populateStandaloneReadPojoEntries(standalonePatchReadCache, standalonePatchReadKeys);
                standalonePatchValueA = repeat('a', 1024);
                standalonePatchValueB = repeat('b', 1024);
                for (int i = 0; i < 1100; i++) {
                    standalonePatchReadCache.put("patch-seed-" + i, standalonePatchValueA);
                }
                standalonePatchReadCache.put("patch-mutator", standalonePatchValueA);
                standalonePatchReadCache.flushAsync().get();
            }
            if (needsMemoryRead || needsCaffeineMemoryRead) {
                memoryRecordWeight = PayloadCodec.measureEncodedSize(
                        record, ModelFactory.metadata(BenchmarkRecord.class));
                long capacityBytes = Math.multiplyExact(memoryCapacityKb, 1024L);
                long targetWorkingSetBytes = (capacityBytes / 100L) * occupancyPercent
                        + ((capacityBytes % 100L) * occupancyPercent) / 100L;
                long entryCount = targetWorkingSetBytes / memoryRecordWeight;
                if (entryCount < 1L) {
                    throw new IllegalArgumentException("The selected memory capacity/occupancy cannot hold one benchmark record");
                }
                if (entryCount > (1L << 20)) {
                    throw new IllegalArgumentException("Memory benchmark working set exceeds 1,048,576 records");
                }
                memoryReadKeys = createKeys("memory-read:", (int) entryCount);
                if (needsMemoryRead) {
                    memoryCache = Clorine.createMemoryOnly(new CacheConfig(
                            memoryCapacityKb, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
                }
                if (needsCaffeineMemoryRead) {
                    caffeineMemoryCache = Caffeine.newBuilder()
                            .maximumWeight(capacityBytes)
                            .weigher((String key, BenchmarkRecord value) -> memoryRecordWeight)
                            .build();
                }
                for (String key : memoryReadKeys) {
                    if (memoryCache != null) memoryCache.put(key, record);
                    if (caffeineMemoryCache != null) caffeineMemoryCache.put(key, record);
                }
                if (caffeineMemoryCache != null) caffeineMemoryCache.cleanUp();
                if (names.contains("memory_read_typed")) {
                    typedMemoryCache = memoryCache.typed(BenchmarkRecord.class);
                }
                // Verify the identical working set is fully resident wherever it was built.
                for (String key : memoryReadKeys) {
                    if (memoryCache != null && memoryCache.get(key, BenchmarkRecord.class) == null) {
                        throw new IllegalStateException("Clorine memory benchmark fixture is not a 100% hit set: " + key);
                    }
                    if (caffeineMemoryCache != null && caffeineMemoryCache.getIfPresent(key) == null) {
                        throw new IllegalStateException("Caffeine memory benchmark fixture is not a 100% hit set: " + key);
                    }
                }
            }
            if (needsDiskRead) {
                diskReadCache = createDiskCache("disk-read", 1L);
                diskReadKeys = createKeys("disk-read:");
                for (String key : diskReadKeys) diskReadCache.put(key, record);
                diskReadCache.flushAsync().get();
            }
            if (needsDeleteReadMix) {
                deleteReadCache = createDiskCache("delete-read-mix", 1L);
                deleteReadKeys = createKeys("delete-read:", 512);
                deleteMutationKeys = createKeys("delete-mutation:", 512);
                populateDeleteReadFixture();
            }
            if (needsMix) {
                mixDiskBacked = mixMemoryCapacityKb == 0L;
                if (!mixDiskBacked) {
                    mixCache = Clorine.createMemoryOnly(new CacheConfig(
                            mixMemoryCapacityKb, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
                } else {
                    mixCache = createDiskCache("mix", mixL1CapacityKb, mixDiskCapacityKb);
                }
                mixKeys = createKeys("mix:", mixKeyCount);
                mixKeyMask = mixKeyCount - 1;
                populateMixFixture();
            }
            if (needsDiskWrite) {
                diskWriteCache = createDiskCache("disk-write", 1L);
                diskWriteKeys = createKeys("disk-write:");
            }
            if (needsPojoSameKeyWriteChurn) {
                Path sameKeyDirectory = Files.createDirectory(root.resolve("pojo-same-key-write-churn"));
                pojoSameKeyWriteCache = Clorine.create(sameKeyDirectory.toFile(), new CacheConfig(
                        1L, DISK_CAPACITY_KB, STANDALONE_MAX_PENDING_OPERATIONS));
            }
            if (needsEmptyDisk) {
                Path emptyDirectory = Files.createDirectory(root.resolve("empty-disk"));
                emptyDiskCache = Clorine.create(emptyDirectory.toFile(), new CacheConfig(
                        1L, DISK_CAPACITY_KB, 65536));
                emptyMissKeys = createKeys("empty-miss:");
            }

            if (diskReadCache != null) {
                for (int i = 0; i < KEY_COUNT; i++) {
                    if (diskReadCache.get(diskReadKeys[i], BenchmarkRecord.class) == null) {
                        throw new IllegalStateException("Disk read fixture is missing: " + i);
                    }
                }
            }
            if (mixCache != null && mixCache.get(mixKeys[mixKeys.length - 1], BenchmarkRecord.class) == null) {
                throw new IllegalStateException("Mixed workload fixture is missing");
            }
        }

        void resetMixFixture(String workloadName) throws Exception {
            if ("mix".equals(workloadName)) {
                mixCache.clear();
                populateMixFixture();
            } else if ("delete_read_mix".equals(workloadName) && deleteReadCache != null) {
                populateDeleteReadFixture();
            }
        }

        void finishWorkload(String workloadName) throws Exception {
            if ("pojo_same_key_write_churn".equals(workloadName) && pojoSameKeyWriteCache != null) {
                // Drain the coalescing queue outside the measured submission interval.
                pojoSameKeyWriteCache.flushAsync().get();
            }
            if ("delete_read_mix".equals(workloadName) && deleteReadCache != null) {
                deleteReadCache.flushAsync().get();
            }
            if ("empty_disk_remove".equals(workloadName) && emptyDiskCache != null) {
                // Keep task draining outside the measured remove() interval, but before the
                // next trial so bounded queues do not accumulate work across samples.
                emptyDiskCache.flushAsync().get();
            }
        }

        private void populateDeleteReadFixture() throws Exception {
            deleteReadCache.clear();
            int pendingWrites = 0;
            for (String key : deleteReadKeys) {
                deleteReadCache.put(key, record);
                if (++pendingWrites >= MIX_FIXTURE_FLUSH_INTERVAL) {
                    deleteReadCache.flushAsync().get();
                    pendingWrites = 0;
                }
            }
            for (String key : deleteMutationKeys) {
                deleteReadCache.put(key, record);
                if (++pendingWrites >= MIX_FIXTURE_FLUSH_INTERVAL) {
                    deleteReadCache.flushAsync().get();
                    pendingWrites = 0;
                }
            }
            deleteReadCache.flushAsync().get();
        }

        private void populateMixFixture() throws Exception {
            int pendingWrites = 0;
            for (String key : mixKeys) {
                mixCache.put(key, record);
                // Keep fixture population below the bounded disk queue capacity.
                if (mixDiskBacked && ++pendingWrites >= MIX_FIXTURE_FLUSH_INTERVAL) {
                    mixCache.flushAsync().get();
                    pendingWrites = 0;
                }
            }
            mixCache.flushAsync().get();
        }

        private Cache createStandaloneReadCache(String directoryName, long memoryCapacityKb,
                                                boolean largeStandaloneNamespace) throws IOException {
            Path directory = Files.createDirectory(root.resolve(directoryName));
            long diskCapacityKb = largeStandaloneNamespace ? 16L * 1024L : DISK_CAPACITY_KB;
            return Clorine.create(directory.toFile(), new CacheConfig(
                    memoryCapacityKb, diskCapacityKb, STANDALONE_MAX_PENDING_OPERATIONS));
        }

        private void populateStandaloneReadPojoEntries(Cache cache, String[] keys) throws Exception {
            for (String key : keys) {
                cache.put(key, record);
            }
            cache.flushAsync().get();
        }

        private static String repeat(char value, int length) {
            char[] chars = new char[length];
            Arrays.fill(chars, value);
            return new String(chars);
        }

        private String[] createKeys(String prefix) {
            return createKeys(prefix, KEY_COUNT);
        }

        private String[] createKeys(String prefix, int count) {
            String[] keys = new String[count];
            for (int i = 0; i < keys.length; i++) keys[i] = prefix + i;
            return keys;
        }

        private Cache createDiskCache(String directoryName, long memoryCapacityKb) throws IOException {
            return createDiskCache(directoryName, memoryCapacityKb, DISK_CAPACITY_KB);
        }

        private Cache createDiskCache(String directoryName, long memoryCapacityKb,
                                      long diskCapacityKb) throws IOException {
            Path directory = Files.createDirectory(root.resolve(directoryName));
            return Clorine.create(directory.toFile(), new CacheConfig(
                    memoryCapacityKb, diskCapacityKb, MAX_PENDING_OPERATIONS));
        }

        void close() throws Exception {
            Exception failure = null;
            for (Cache cache : new Cache[] { memoryCache, diskReadCache, deleteReadCache, diskWriteCache,
                    pojoSameKeyWriteCache, emptyDiskCache, mixCache, standaloneMemoryCache, standaloneDiskCache, standaloneNestedMemoryCache,
                    standaloneNestedDiskCache, standaloneSnapshotReadCache, standalonePatchReadCache }) {
                if (cache != null) {
                    try { cache.flushAsync().get(); }
                    catch (Exception e) {
                        if (failure == null) failure = e;
                        else failure.addSuppressed(e);
                    }
                    try { cache.close(); }
                    catch (RuntimeException e) {
                        if (failure == null) failure = e;
                        else failure.addSuppressed(e);
                    }
                }
            }
            if (caffeineMemoryCache != null) {
                caffeineMemoryCache.invalidateAll();
                caffeineMemoryCache.cleanUp();
            }
            if (root != null && Files.exists(root)) {
                try {
                    Files.walkFileTree(root, new SimpleFileVisitor<Path>() {
                        @Override public FileVisitResult visitFile(Path file, BasicFileAttributes attributes)
                                throws IOException {
                            Files.delete(file);
                            return FileVisitResult.CONTINUE;
                        }
                        @Override public FileVisitResult postVisitDirectory(Path directory, IOException error)
                                throws IOException {
                            if (error != null) throw error;
                            Files.delete(directory);
                            return FileVisitResult.CONTINUE;
                        }
                    });
                } catch (IOException e) {
                    if (failure == null) failure = e;
                    else failure.addSuppressed(e);
                }
            }
            if (failure != null) throw failure;
        }
    }

    /** Fixed POJO model used identically across all cache workloads. */
    public static final class BenchmarkRecord {
        private long id;
        private int revision;
        private boolean enabled;
        private float score;
        private String body;
        private int[] samples;
        private String[] labels;

        public BenchmarkRecord() { }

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

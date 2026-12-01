package com.clorabase.clorine;

import com.clorabase.clorine.Cache;
import com.clorabase.clorine.CacheConfig;
import com.clorabase.clorine.Clorine;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HashMap;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Locale;
import java.util.SplittableRandom;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Standalone distributed-key throughput harness.
 *
 * <p>This class has no JUnit or third-party dependency. Compile it together with
 * {@code src/main/java}, then run, for example:
 *
 * <pre>
 * java com.clorabase.clorine.PerformanceTest --threads=1,4,8 --trials=5 --warmup=true --operations=100000
 * java com.clorabase.clorine.PerformanceTest --workloads=memory_get_distributed,memory_miss_distributed,memory_mix_80_15_5_distributed --threads=1,4,8
 * </pre>
 *
 * <p>Every read workload rotates across 2,048 keys; no hot-key read workload is included.
 * {@code --threads} accepts one count or a comma-separated list. {@code --operations} is
 * the number of operations performed by each worker in each trial. Thread creation and
 * readiness synchronization are outside the measured interval.
 *
 * <p>Disk writes are flushed in batches so reported throughput includes completed writes
 * without paying a flush-barrier cost for every individual operation.
 */
public final class PerformanceTest {
    private static final int DEFAULT_TRIALS = 3;
    private static final boolean DEFAULT_WARMUP = true;
    private static final int DEFAULT_OPERATIONS = 10000;
    private static final int DEFAULT_THREADS = 1;

    private static final int KEY_COUNT = 2048;
    private static final int KEY_MASK = KEY_COUNT - 1;
    private static final int KEY_STRIDE = 97;
    private static final int WORKER_KEY_OFFSET = 251;
    private static final int STANDALONE_KEY_COUNT = 256;
    private static final int STANDALONE_KEY_MASK = STANDALONE_KEY_COUNT - 1;
    private static final int STANDALONE_MIX_KEY_COUNT = 64;
    private static final int STANDALONE_MIX_KEY_MASK = STANDALONE_MIX_KEY_COUNT - 1;
    private static final long MEMORY_CAPACITY_KB = 64L * 1024L;
    private static final long DISK_CAPACITY_KB = 512L * 1024L;
    private static final int MAX_PENDING_OPERATIONS = 4096;
    private static final int DISK_WRITE_FLUSH_BATCH = 64;
    private static final int PAYLOAD_BYTES = 1024;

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
            state.setup(workloads);
            List<WorkloadResult> results = new ArrayList<WorkloadResult>();

            for (int threadCount : parameters.threads) {
                if (parameters.warmup) {
                    for (Workload workload : workloads) {
                        state.resetMixFixture(workload.name);
                        executeUnmeasured(workload, state, parameters.operations, threadCount);
                    }
                }

                List<WorkloadResult> threadResults = new ArrayList<WorkloadResult>();
                for (Workload workload : workloads) {
                    threadResults.add(new WorkloadResult(workload.name, threadCount, parameters.trials));
                }

                // Rotate workload order between trials to reduce fixed-order thermal/cache bias.
                for (int trial = 0; trial < parameters.trials; trial++) {
                    for (int offset = 0; offset < workloads.size(); offset++) {
                        int workloadIndex = (trial + offset) % workloads.size();
                        Workload workload = workloads.get(workloadIndex);
                        state.resetMixFixture(workload.name);
                        double throughput = measure(workload, state, parameters.operations, threadCount);
                        threadResults.get(workloadIndex).add(throughput);
                    }
                }
                results.addAll(threadResults);
            }

            report = formatResults(parameters, results);
        } finally {
            state.close();
        }
        // Emit success only after cache shutdown and temporary-directory cleanup also succeed.
        System.out.println(report);
    }

    private static List<Workload> createWorkloads() {
        List<Workload> workloads = new ArrayList<Workload>();

        workloads.add(new Workload("memory_get_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 0;
                for (int i = 0; i < operations; i++) {
                    BenchmarkRecord value = state.memoryCache.get(
                            keyAt(state.memoryReadKeys, workerIndex, i), BenchmarkRecord.class);
                    accumulator = 31 * accumulator + System.identityHashCode(value);
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("memory_get_async_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                int accumulator = 0;
                for (int i = 0; i < operations; i++) {
                    BenchmarkRecord value = state.memoryCache.getAsync(
                            keyAt(state.memoryReadKeys, workerIndex, i), BenchmarkRecord.class).get();
                    accumulator = 31 * accumulator + System.identityHashCode(value);
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("memory_put_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                for (int i = 0; i < operations; i++) {
                    state.memoryCache.put(keyAt(state.memoryWriteKeys, workerIndex, i), state.record);
                }
                return state.record;
            }
        });

        workloads.add(new Workload("memory_miss_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                long misses = 0L;
                for (int i = 0; i < operations; i++) {
                    if (state.memoryCache.get(keyAt(state.memoryMissKeys, workerIndex, i),
                            BenchmarkRecord.class) == null) {
                        misses++;
                    }
                }
                // Return a non-null value so the harness can consume the worker result.
                return Long.valueOf(misses + state.record.id);
            }
        });

        workloads.add(new Workload("memory_mix_80_15_5_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                SplittableRandom random = new SplittableRandom(12345L + workerIndex);
                int accumulator = 0;
                for (int i = 0; i < operations; i++) {
                    String key = keyAt(state.memoryMixKeys, workerIndex, i);
                    int choice = random.nextInt(100);
                    if (choice < 80) {
                        BenchmarkRecord value = state.memoryMixCache.get(key, BenchmarkRecord.class);
                        accumulator = 31 * accumulator + System.identityHashCode(value);
                    } else if (choice < 95) {
                        state.memoryMixCache.put(key, state.record);
                    } else {
                        state.memoryMixCache.remove(key);
                    }
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("standalone_get_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 0;
                for (int i = 0; i < operations; i++) {
                    String value = state.standaloneStringCache.get(
                            standaloneKeyAt(state.standaloneStringKeys, workerIndex, i), String.class);
                    accumulator = 31 * accumulator + System.identityHashCode(value);
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("standalone_array_get_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 0;
                for (int i = 0; i < operations; i++) {
                    int[] value = state.standaloneArrayCache.get(
                            standaloneKeyAt(state.standaloneArrayKeys, workerIndex, i), int[].class);
                    accumulator = 31 * accumulator + System.identityHashCode(value);
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("standalone_map_get_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 0;
                for (int i = 0; i < operations; i++) {
                    Map<?, ?> value = state.standaloneMapCache.get(
                            standaloneKeyAt(state.standaloneMapKeys, workerIndex, i), Map.class);
                    accumulator = 31 * accumulator + System.identityHashCode(value);
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("standalone_put_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                for (int i = 0; i < operations; i++) {
                    state.standalonePutCache.put(
                            standaloneKeyAt(state.standalonePutKeys, workerIndex, i), state.standalonePutPayload);
                }
                return state.standalonePutPayload;
            }
        });

        workloads.add(new Workload("standalone_mix_80_15_5_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                SplittableRandom random = new SplittableRandom(54321L + workerIndex);
                int accumulator = 0;
                for (int i = 0; i < operations; i++) {
                    String key = standaloneMixKeyAt(state.standaloneMixKeys, workerIndex, i);
                    int choice = random.nextInt(100);
                    if (choice < 80) {
                        String value = state.standaloneMixCache.get(key, String.class);
                        accumulator = 31 * accumulator + System.identityHashCode(value);
                    } else if (choice < 95) {
                        state.standaloneMixCache.put(key, state.standaloneMixPayload);
                    } else {
                        state.standaloneMixCache.remove(key);
                    }
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("standalone_disk_put_completed_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                int pendingInBatch = 0;
                for (int i = 0; i < operations; i++) {
                    state.standaloneDiskWriteCache.put(
                            standaloneMixKeyAt(state.standaloneDiskWriteKeys, workerIndex, i),
                            state.standaloneDiskWritePayload);
                    pendingInBatch++;
                    if (pendingInBatch == DISK_WRITE_FLUSH_BATCH) {
                        state.standaloneDiskWriteCache.flushAsync().get();
                        pendingInBatch = 0;
                    }
                }
                if (pendingInBatch != 0) {
                    state.standaloneDiskWriteCache.flushAsync().get();
                }
                return state.standaloneDiskWritePayload;
            }
        });

        workloads.add(new Workload("disk_get_sync_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) {
                int accumulator = 0;
                for (int i = 0; i < operations; i++) {
                    BenchmarkRecord value = state.diskReadCache.get(
                            keyAt(state.diskReadKeys, workerIndex, i), BenchmarkRecord.class);
                    accumulator = 31 * accumulator + System.identityHashCode(value);
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("disk_get_async_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                int accumulator = 0;
                for (int i = 0; i < operations; i++) {
                    BenchmarkRecord value = state.diskReadCache.getAsync(
                            keyAt(state.diskReadKeys, workerIndex, i), BenchmarkRecord.class).get();
                    accumulator = 31 * accumulator + System.identityHashCode(value);
                }
                return Integer.valueOf(accumulator);
            }
        });

        workloads.add(new Workload("disk_put_completed_distributed") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                int pendingInBatch = 0;
                for (int i = 0; i < operations; i++) {
                    state.diskWriteCache.put(keyAt(state.diskWriteKeys, workerIndex, i), state.record);
                    pendingInBatch++;
                    if (pendingInBatch == DISK_WRITE_FLUSH_BATCH) {
                        state.diskWriteCache.flushAsync().get();
                        pendingInBatch = 0;
                    }
                }
                if (pendingInBatch != 0) {
                    state.diskWriteCache.flushAsync().get();
                }
                return state.record;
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

    private static String keyAt(String[] keys, int workerIndex, int operationIndex) {
        int index = (workerIndex * WORKER_KEY_OFFSET + operationIndex * KEY_STRIDE) & KEY_MASK;
        return keys[index];
    }

    private static String standaloneKeyAt(String[] keys, int workerIndex, int operationIndex) {
        int mask = keys.length - 1;
        int index = (workerIndex * 31 + operationIndex * 37) & mask;
        return keys[index];
    }

    private static String standaloneMixKeyAt(String[] keys, int workerIndex, int operationIndex) {
        int index = (workerIndex * 17 + operationIndex * 13) & (keys.length - 1);
        return keys[index];
    }

    private static void executeUnmeasured(Workload workload, BenchmarkState state,
                                          int operationsPerWorker, int threadCount) throws Exception {
        consume(runWorkers(workload, state, operationsPerWorker, threadCount));
    }

    private static double measure(Workload workload, BenchmarkState state,
                                  int operationsPerWorker, int threadCount) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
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
            executor.shutdown();
            if (!executor.awaitTermination(30L, TimeUnit.SECONDS)) {
                executor.shutdownNow();
                if (!executor.awaitTermination(30L, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Benchmark workers did not terminate");
                }
            }
        }
    }

    private static Object runWorkers(Workload workload, BenchmarkState state,
                                     int operationsPerWorker, int threadCount) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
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
            executor.shutdown();
            if (!executor.awaitTermination(30L, TimeUnit.SECONDS)) {
                executor.shutdownNow();
                if (!executor.awaitTermination(30L, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Benchmark workers did not terminate");
                }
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

    private static String formatResults(Parameters parameters, List<WorkloadResult> results) {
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
        json.append("\"key_count\":").append(KEY_COUNT).append(',');
        json.append("\"standalone_key_count\":").append(STANDALONE_KEY_COUNT).append(',');
        json.append("\"disk_write_flush_batch\":").append(DISK_WRITE_FLUSH_BATCH).append("},");
        json.append("\"parameters\":{");
        json.append("\"trials\":").append(parameters.trials).append(',');
        json.append("\"warmup\":").append(parameters.warmup).append(',');
        json.append("\"operations_per_thread\":").append(parameters.operations);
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

        Parameters(int trials, boolean warmup, int operations, int[] threads, String[] workloads) {
            this.trials = trials;
            this.warmup = warmup;
            this.operations = operations;
            this.threads = threads;
            this.workloads = workloads;
        }

        static Parameters parse(String[] args) {
            int trials = DEFAULT_TRIALS;
            boolean warmup = DEFAULT_WARMUP;
            int operations = DEFAULT_OPERATIONS;
            int[] threads = new int[] { DEFAULT_THREADS };
            String[] workloads = null;
            boolean workloadsSet = false;
            boolean trialsSet = false;
            boolean warmupSet = false;
            boolean operationsSet = false;
            boolean threadsSet = false;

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
                } else {
                    throw new IllegalArgumentException("Unknown parameter: " + name);
                }
            }
            return new Parameters(trials, warmup, operations, threads, workloads);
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
    }

    private abstract static class Workload {
        final String name;
        Workload(String name) { this.name = name; }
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
        Cache memoryMixCache;
        Cache diskReadCache;
        Cache diskWriteCache;
        Cache standaloneStringCache;
        Cache standaloneArrayCache;
        Cache standaloneMapCache;
        Cache standalonePutCache;
        Cache standaloneMixCache;
        Cache standaloneDiskWriteCache;
        BenchmarkRecord record;
        String[] memoryReadKeys;
        String[] memoryWriteKeys;
        String[] memoryMissKeys;
        String[] memoryMixKeys;
        String[] diskReadKeys;
        String[] diskWriteKeys;
        String[] standaloneStringKeys;
        String[] standaloneArrayKeys;
        String[] standaloneMapKeys;
        String[] standalonePutKeys;
        String[] standaloneMixKeys;
        String[] standaloneDiskWriteKeys;
        String standaloneLargePayload;
        String standalonePutPayload;
        String standaloneMixPayload;
        String standaloneDiskWritePayload;
        int[] standaloneArrayPayload;
        Map<String, Object> standaloneMapPayload;

        void setup(List<Workload> workloads) throws Exception {
            Set<String> names = new HashSet<String>();
            for (Workload workload : workloads) names.add(workload.name);
            boolean needsMemory = names.contains("memory_get_distributed")
                    || names.contains("memory_get_async_distributed")
                    || names.contains("memory_put_distributed")
                    || names.contains("memory_miss_distributed");
            boolean needsMemoryMix = names.contains("memory_mix_80_15_5_distributed");
            boolean needsDiskRead = names.contains("disk_get_sync_distributed")
                    || names.contains("disk_get_async_distributed");
            boolean needsDiskWrite = names.contains("disk_put_completed_distributed");
            boolean needsStandaloneString = names.contains("standalone_get_distributed");
            boolean needsStandaloneArray = names.contains("standalone_array_get_distributed");
            boolean needsStandaloneMap = names.contains("standalone_map_get_distributed");
            boolean needsStandalonePut = names.contains("standalone_put_distributed");
            boolean needsStandaloneMix = names.contains("standalone_mix_80_15_5_distributed");
            boolean needsStandaloneDiskWrite = names.contains("standalone_disk_put_completed_distributed");

            root = Files.createTempDirectory("clorine-performance-");
            try {
                record = new BenchmarkRecord(42L, PAYLOAD_BYTES);
                if (needsMemory) {
                    memoryCache = Clorine.createMemoryOnly(new CacheConfig(
                            MEMORY_CAPACITY_KB, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
                    memoryReadKeys = createKeys("memory-read:");
                    memoryWriteKeys = createKeys("memory-write:");
                    memoryMissKeys = createKeys("memory-miss:");
                    for (String key : memoryReadKeys) memoryCache.put(key, record);
                }
                if (needsMemoryMix) {
                    memoryMixCache = Clorine.createMemoryOnly(new CacheConfig(
                            MEMORY_CAPACITY_KB, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
                    memoryMixKeys = createKeys("memory-mix:");
                    for (String key : memoryMixKeys) memoryMixCache.put(key, record);
                }
                if (needsDiskRead) {
                    diskReadCache = createDiskCache("disk-read", 1L);
                    diskReadKeys = createKeys("disk-read:");
                    for (String key : diskReadKeys) diskReadCache.put(key, record);
                    diskReadCache.flushAsync().get();
                }
                if (needsDiskWrite) {
                    diskWriteCache = createDiskCache("disk-write", 1L);
                    diskWriteKeys = createKeys("disk-write:");
                }

                if (needsStandaloneString) {
                    standaloneStringCache = createStandaloneMemoryCache();
                    standaloneStringKeys = createStandaloneKeys("standalone-string:", STANDALONE_KEY_COUNT);
                    standaloneLargePayload = repeat('s', 2048);
                    for (String key : standaloneStringKeys) standaloneStringCache.put(key, standaloneLargePayload);
                }
                if (needsStandaloneArray) {
                    standaloneArrayCache = createStandaloneMemoryCache();
                    standaloneArrayKeys = createStandaloneKeys("standalone-array:", STANDALONE_KEY_COUNT);
                    standaloneArrayPayload = new int[512];
                    for (int i = 0; i < standaloneArrayPayload.length; i++) standaloneArrayPayload[i] = i;
                    for (String key : standaloneArrayKeys) standaloneArrayCache.put(key, standaloneArrayPayload);
                }
                if (needsStandaloneMap) {
                    standaloneMapCache = createStandaloneMemoryCache();
                    standaloneMapKeys = createStandaloneKeys("standalone-map:", STANDALONE_KEY_COUNT);
                    Map<String, Object> nested = new HashMap<String, Object>();
                    nested.put("enabled", Boolean.TRUE);
                    nested.put("samples", new int[128]);
                    standaloneMapPayload = new HashMap<String, Object>();
                    standaloneMapPayload.put("body", repeat('m', 512));
                    standaloneMapPayload.put("nested", nested);
                    for (String key : standaloneMapKeys) standaloneMapCache.put(key, standaloneMapPayload);
                }
                if (needsStandalonePut) {
                    standalonePutCache = createStandaloneMemoryCache();
                    standalonePutKeys = createStandaloneKeys("standalone-put:", STANDALONE_MIX_KEY_COUNT);
                    standalonePutPayload = "put-" + repeat('p', 124);
                    for (String key : standalonePutKeys) standalonePutCache.put(key, standalonePutPayload);
                }
                if (needsStandaloneMix) {
                    standaloneMixCache = createStandaloneMemoryCache();
                    standaloneMixKeys = createStandaloneKeys("standalone-mix:", STANDALONE_MIX_KEY_COUNT);
                    standaloneMixPayload = "mix-" + repeat('x', 124);
                    for (String key : standaloneMixKeys) standaloneMixCache.put(key, standaloneMixPayload);
                }
                if (needsStandaloneDiskWrite) {
                    standaloneDiskWriteCache = createDiskCache("standalone-disk-write", 64L * 1024L);
                    standaloneDiskWriteKeys = createStandaloneKeys("standalone-disk:", STANDALONE_MIX_KEY_COUNT);
                    standaloneDiskWritePayload = "disk-" + repeat('d', 123);
                    for (String key : standaloneDiskWriteKeys) standaloneDiskWriteCache.put(key, standaloneDiskWritePayload);
                    standaloneDiskWriteCache.flushAsync().get();
                }

                // Confirm only the fixtures required by the selected workloads.
                if (memoryCache != null) {
                    for (int i = 0; i < KEY_COUNT; i++) {
                        if (memoryCache.get(memoryReadKeys[i], BenchmarkRecord.class) == null) {
                            throw new IllegalStateException("Memory read fixture is missing: " + i);
                        }
                    }
                }
                if (diskReadCache != null) {
                    for (int i = 0; i < KEY_COUNT; i++) {
                        if (diskReadCache.get(diskReadKeys[i], BenchmarkRecord.class) == null) {
                            throw new IllegalStateException("Disk read fixture is missing: " + i);
                        }
                    }
                }
            } catch (Exception failure) {
                try { close(); } catch (Exception cleanupFailure) { failure.addSuppressed(cleanupFailure); }
                throw failure;
            }
        }

        void resetMixFixture(String workloadName) {
            if ("memory_mix_80_15_5_distributed".equals(workloadName)) {
                memoryMixCache.clear();
                for (String key : memoryMixKeys) memoryMixCache.put(key, record);
            } else if ("standalone_mix_80_15_5_distributed".equals(workloadName)) {
                standaloneMixCache.clear();
                for (String key : standaloneMixKeys) {
                    standaloneMixCache.put(key, standaloneMixPayload);
                }
            }
        }

        private String[] createKeys(String prefix) {
            String[] keys = new String[KEY_COUNT];
            for (int i = 0; i < keys.length; i++) keys[i] = prefix + i;
            return keys;
        }

        private String[] createStandaloneKeys(String prefix, int count) {
            String[] keys = new String[count];
            for (int i = 0; i < keys.length; i++) keys[i] = prefix + i;
            return keys;
        }

        private Cache createStandaloneMemoryCache() {
            return Clorine.createMemoryOnly(new CacheConfig(
                    MEMORY_CAPACITY_KB, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
        }

        private static String repeat(char value, int count) {
            char[] characters = new char[count];
            Arrays.fill(characters, value);
            return new String(characters);
        }

        private Cache createDiskCache(String directoryName, long memoryCapacityKb) throws IOException {
            Path directory = Files.createDirectory(root.resolve(directoryName));
            return Clorine.create(directory.toFile(), new CacheConfig(
                    memoryCapacityKb, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
        }

        void close() throws Exception {
            Exception failure = null;
            for (Cache cache : new Cache[] { memoryCache, memoryMixCache, diskReadCache, diskWriteCache,
                    standaloneStringCache, standaloneArrayCache, standaloneMapCache, standalonePutCache,
                    standaloneMixCache, standaloneDiskWriteCache }) {
                if (cache != null) {
                    try { cache.close(); }
                    catch (RuntimeException e) {
                        if (failure == null) failure = e; else failure.addSuppressed(e);
                    }
                }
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
                    if (failure == null) failure = e; else failure.addSuppressed(e);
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

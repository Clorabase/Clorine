package com.clorabase.clorine;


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
import java.util.Locale;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Dependency-free distributed-key throughput harness for the four synchronous workloads:
 * memory read, disk read, a 75% read / 25% write mix, and durable disk write.
 *
 * <p>This class has no JUnit or third-party dependency. Compile it together with
 * {@code src/main/java}, then run, for example:
 *
 * <pre>
 * java com.clorabase.clorine.PerformanceTest --threads=1,4,8 --trials=5 --warmup=true --operations=100000
 * java com.clorabase.clorine.PerformanceTest --workloads=memory_read,disk_read,mix,disk_write --threads=1,4,8
 * </pre>
 *
 * <p>Read workloads rotate across 2,048 keys. {@code --threads} accepts one count or a
 * comma-separated list. {@code --operations} is the number of operations performed by
 * each worker in each trial. Thread creation and readiness synchronization are outside
 * the measured interval. Disk writes include a flush barrier for every operation.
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
    private static final long MEMORY_CAPACITY_KB = 64L * 1024L;
    private static final long DISK_CAPACITY_KB = 512L * 1024L;
    private static final int MAX_PENDING_OPERATIONS = 4096;
    private static final int MAX_MUTATIONS_BEFORE_FLUSH = 8;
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
                    threadResults.add(new WorkloadResult(workload.displayName, threadCount, parameters.trials));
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
        List<Workload> workloads = new ArrayList<Workload>(4);

        workloads.add(new Workload("memory_read", "Memory read") {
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

        workloads.add(new Workload("disk_read", "Disk read") {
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

        workloads.add(new Workload("mix", "Mix 75R/25W") {
            @Override
            Object execute(BenchmarkState state, int operations, int workerIndex) throws Exception {
                SplittableRandom random = new SplittableRandom(12345L + workerIndex);
                int accumulator = 0;
                int pendingMutations = 0;
                for (int i = 0; i < operations; i++) {
                    String key = keyAt(state.mixKeys, workerIndex, i);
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
                for (int i = 0; i < operations; i++) {
                    state.diskWriteCache.put(
                            keyAt(state.diskWriteKeys, workerIndex, i), state.record);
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
        json.append("\"key_count\":").append(KEY_COUNT).append("},");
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
        Cache diskReadCache;
        Cache diskWriteCache;
        Cache mixCache;
        BenchmarkRecord record;
        String[] memoryReadKeys;
        String[] diskReadKeys;
        String[] diskWriteKeys;
        String[] mixKeys;

        void setup(List<Workload> workloads) throws Exception {
            Set<String> names = new HashSet<String>();
            for (Workload workload : workloads) names.add(workload.name);
            boolean needsMemoryRead = names.contains("memory_read");
            boolean needsDiskRead = names.contains("disk_read");
            boolean needsMix = names.contains("mix");
            boolean needsDiskWrite = names.contains("disk_write");

            root = Files.createTempDirectory("clorine-performance-");
            try {
                record = new BenchmarkRecord(42L, PAYLOAD_BYTES);
                if (needsMemoryRead) {
                    memoryCache = Clorine.createMemoryOnly(new CacheConfig(
                            MEMORY_CAPACITY_KB, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
                    memoryReadKeys = createKeys("memory-read:");
                    for (String key : memoryReadKeys) memoryCache.put(key, record);
                }
                if (needsDiskRead) {
                    diskReadCache = createDiskCache("disk-read", 1L);
                    diskReadKeys = createKeys("disk-read:");
                    for (String key : diskReadKeys) diskReadCache.put(key, record);
                    diskReadCache.flushAsync().get();
                }
                if (needsMix) {
                    mixCache = createDiskCache("mix", 128L * 1024L);
                    mixKeys = createKeys("mix:");
                    for (String key : mixKeys) mixCache.put(key, record);
                    mixCache.flushAsync().get();
                }
                if (needsDiskWrite) {
                    diskWriteCache = createDiskCache("disk-write", 1L);
                    diskWriteKeys = createKeys("disk-write:");
                }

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
                if (mixCache != null && mixCache.get(mixKeys[0], BenchmarkRecord.class) == null) {
                    throw new IllegalStateException("Mixed workload fixture is missing");
                }
            } catch (Exception failure) {
                try { close(); } catch (Exception cleanupFailure) { failure.addSuppressed(cleanupFailure); }
                throw failure;
            }
        }

        void resetMixFixture(String workloadName) throws Exception {
            if ("mix".equals(workloadName)) {
                mixCache.clear();
                for (String key : mixKeys) mixCache.put(key, record);
                mixCache.flushAsync().get();
            }
        }

        private String[] createKeys(String prefix) {
            String[] keys = new String[KEY_COUNT];
            for (int i = 0; i < keys.length; i++) keys[i] = prefix + i;
            return keys;
        }

        private Cache createDiskCache(String directoryName, long memoryCapacityKb) throws IOException {
            Path directory = Files.createDirectory(root.resolve(directoryName));
            return Clorine.create(directory.toFile(), new CacheConfig(
                    memoryCapacityKb, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
        }

        void close() throws Exception {
            Exception failure = null;
            for (Cache cache : new Cache[] { memoryCache, diskReadCache, diskWriteCache, mixCache }) {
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

package com.clorabase.clorine;

import org.jspecify.annotations.NonNull;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Future;

/**
 * Standalone, single-threaded Clorine throughput harness.
 *
 * <p>This class is deliberately outside {@code src/test}; it has no JUnit or other
 * third-party dependency. Compile it together with {@code src/main/java}, then run:
 * <pre>
 * java io.clorine.performance.PerformanceTest --trials=5 --warmup=true --operations=100000
 * </pre>
 * The program writes one JSON document to standard output. Each measured trial executes
 * exactly {@code operations} cache operations for each workload. Warmup, fixture creation,
 * fixture validation, cache shutdown, and temporary-directory cleanup are not timed.
 *
 * <p>Workloads isolate short and 64-character L1 hits, memory writes/serialization,
 * synchronous L2 reads, asynchronous L2 reads, and completed disk writes. The optional
 * {@code --l1-only=true} mode isolates the three L1 read workloads. Disk writes are flushed
 * in batches of {@value #DISK_WRITE_FLUSH_BATCH} so measured throughput includes completion
 * of every write without a separate flush-barrier cost for each individual write.
 */
public final class PerformanceTest {
    private static final int DEFAULT_TRIALS = 3;
    private static final boolean DEFAULT_WARMUP = true;
    private static final int DEFAULT_OPERATIONS = 10000;

    private static final long MEMORY_CAPACITY_KB = 16L * 1024L;
    private static final long DISK_CAPACITY_KB = 128L * 1024L;
    private static final int MAX_PENDING_OPERATIONS = 1024;
    private static final int DISK_WRITE_FLUSH_BATCH = 64;
    private static final int PAYLOAD_BYTES = 1024;
    private static final String LONG_MEMORY_KEY = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    private PerformanceTest() {
    }

    public static void main(String[] args) {
        try {
            Parameters parameters = Parameters.parse(args);
            run(parameters);
        } catch (Throwable failure) {
            String message = failure.getMessage();
            if (message == null || message.isEmpty()) {
                message = failure.getClass().getName();
            }
            System.out.println("{\"benchmark\":\"Clorine.PerformanceTest\"," + "\"status\":\"error\",\"error\":\"" + jsonEscape(message) + "\"}");
            System.exit(2);
        }
    }

    private static void run(Parameters parameters) throws Exception {
        BenchmarkState state = new BenchmarkState();
        String report;
        try {
            state.setup();
            List<Workload> workloads = selectWorkloads(createWorkloads(state), parameters.l1Only);

            if (parameters.warmup) {
                for (Workload workload : workloads) {
                    executeUnmeasured(workload, parameters.operations);
                }
            }

            List<WorkloadResult> results = new ArrayList<>();
            for (Workload workload : workloads) {
                results.add(new WorkloadResult(workload.name, parameters.trials));
            }

            // Rotate workload order between trials to reduce fixed-order thermal/cache bias.
            for (int trial = 0; trial < parameters.trials; trial++) {
                for (int offset = 0; offset < workloads.size(); offset++) {
                    int workloadIndex = (trial + offset) % workloads.size();
                    Workload workload = workloads.get(workloadIndex);
                    double throughput = measure(workload, parameters.operations);
                    results.get(workloadIndex).add(throughput);
                }
            }

            report = formatResults(parameters, results);
        } finally {
            state.close();
        }
        // Emit success only after fixture shutdown and temporary-file cleanup also succeed.
        System.out.println(report);
    }

    private static List<Workload> createWorkloads(final BenchmarkState state) {
        List<Workload> workloads = new ArrayList<>();

        workloads.add(new Workload("memory_get") {
            @Override
            Object execute(int operations) {
                BenchmarkRecord last = null;
                for (int i = 0; i < operations; i++) {
                    last = state.memoryCache.get("hot", BenchmarkRecord.class);
                }
                return last;
            }
        });

        workloads.add(new Workload("memory_get_64") {
            @Override
            Object execute(int operations) {
                BenchmarkRecord last = null;
                for (int i = 0; i < operations; i++) {
                    last = state.memoryCache.get(LONG_MEMORY_KEY, BenchmarkRecord.class);
                }
                return last;
            }
        });

        workloads.add(new Workload("memory_get_async_64") {
            @Override
            Object execute(int operations) throws Exception {
                BenchmarkRecord last = null;
                for (int i = 0; i < operations; i++) {
                    last = state.memoryCache.getAsync(LONG_MEMORY_KEY, BenchmarkRecord.class).get();
                }
                return last;
            }
        });

        workloads.add(new Workload("memory_put") {
            @Override
            Object execute(int operations) {
                for (int i = 0; i < operations; i++) {
                    state.memoryCache.put("write", state.record);
                }
                return state.record;
            }
        });

        workloads.add(new Workload("disk_get_sync") {
            @Override
            Object execute(int operations) {
                BenchmarkRecord last = null;
                for (int i = 0; i < operations; i++) {
                    last = state.diskReadCache.get("hot", BenchmarkRecord.class);
                }
                return last;
            }
        });

        workloads.add(new Workload("disk_get_async") {
            @Override
            Object execute(int operations) throws Exception {
                BenchmarkRecord last = null;
                for (int i = 0; i < operations; i++) {
                    Future<BenchmarkRecord> future = state.diskAsyncReadCache.getAsync("hot", BenchmarkRecord.class);
                    last = future.get();
                }
                return last;
            }
        });

        workloads.add(new Workload("disk_put_completed") {
            @Override
            Object execute(int operations) throws Exception {
                int pendingInBatch = 0;
                for (int i = 0; i < operations; i++) {
                    state.diskWriteCache.put("write", state.record);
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

    private static List<Workload> selectWorkloads(List<Workload> workloads, boolean l1Only) {
        if (!l1Only) {
            return workloads;
        }
        List<Workload> selected = new ArrayList<>();
        for (Workload workload : workloads) {
            if ("memory_get".equals(workload.name) || "memory_get_64".equals(workload.name) || "memory_get_async_64".equals(workload.name)) {
                selected.add(workload);
            }
        }
        return selected;
    }

    private static void executeUnmeasured(Workload workload, int operations) throws Exception {
        Object result = workload.execute(operations);
        consume(result);
    }

    private static double measure(Workload workload, int operations) throws Exception {
        long start = System.nanoTime();
        Object result = workload.execute(operations);
        long elapsedNanos = System.nanoTime() - start;
        consume(result);
        if (elapsedNanos <= 0L) {
            throw new IllegalStateException("The system timer returned a non-positive duration");
        }
        return ((double) operations * 1000000000.0d) / (double) elapsedNanos;
    }

    private static void consume(Object result) {
        if (result == null) {
            throw new IllegalStateException("Benchmark workload returned no cached value");
        }
    }

    private static String formatResults(Parameters parameters, List<WorkloadResult> results) {
        StringBuilder json = new StringBuilder(1024);
        json.append('{');
        json.append("\"benchmark\":\"Clorine.PerformanceTest\",");
        json.append("\"status\":\"ok\",");
        json.append("\"unit\":\"operations/second\",");
        json.append("\"execution\":{\"threads\":1,\"workloads\":").append(results.size()).append(',').append("\"warmup_passes_per_workload\":").append(parameters.warmup ? 1 : 0).append(',').append("\"disk_write_flush_batch\":").append(DISK_WRITE_FLUSH_BATCH).append("},");
        json.append("\"parameters\":{");
        json.append("\"trials\":").append(parameters.trials).append(',');
        json.append("\"warmup\":").append(parameters.warmup).append(',');
        json.append("\"operations\":").append(parameters.operations).append(',');
        json.append("\"l1_only\":").append(parameters.l1Only);
        json.append("},\"results\":[");

        for (int i = 0; i < results.size(); i++) {
            if (i != 0) {
                json.append(',');
            }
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
                case '"':
                    escaped.append("\\\"");
                    break;
                case '\\':
                    escaped.append("\\\\");
                    break;
                case '\b':
                    escaped.append("\\b");
                    break;
                case '\f':
                    escaped.append("\\f");
                    break;
                case '\n':
                    escaped.append("\\n");
                    break;
                case '\r':
                    escaped.append("\\r");
                    break;
                case '\t':
                    escaped.append("\\t");
                    break;
                default:
                    if (c < 0x20) {
                        escaped.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        escaped.append(c);
                    }
            }
        }
        return escaped.toString();
    }

    private record Parameters(int trials, boolean warmup, int operations, boolean l1Only) {

        static Parameters parse(String[] args) {
            int trials = DEFAULT_TRIALS;
            boolean warmup = DEFAULT_WARMUP;
            int operations = DEFAULT_OPERATIONS;
            boolean trialsSet = false;
            boolean warmupSet = false;
            boolean operationsSet = false;
            boolean l1Only = false;
            boolean l1OnlySet = false;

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

                switch (name) {
                    case "trials" -> {
                        if (trialsSet) {
                            throw new IllegalArgumentException("Duplicate parameter: trials");
                        }
                        trials = parsePositiveInt("trials", value);
                        trialsSet = true;
                    }
                    case "warmup" -> {
                        if (warmupSet) {
                            throw new IllegalArgumentException("Duplicate parameter: warmup");
                        }
                        if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
                            throw new IllegalArgumentException("warmup must be true or false");
                        }
                        warmup = Boolean.parseBoolean(value);
                        warmupSet = true;
                    }
                    case "operations" -> {
                        if (operationsSet) {
                            throw new IllegalArgumentException("Duplicate parameter: operations");
                        }
                        operations = parsePositiveInt("operations", value);
                        operationsSet = true;
                    }
                    case "l1-only" -> {
                        if (l1OnlySet) {
                            throw new IllegalArgumentException("Duplicate parameter: l1-only");
                        }
                        if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
                            throw new IllegalArgumentException("l1-only must be true or false");
                        }
                        l1Only = Boolean.parseBoolean(value);
                        l1OnlySet = true;
                    }
                    case null, default ->
                            throw new IllegalArgumentException("Unknown parameter: " + name);
                }
            }
            return new Parameters(trials, warmup, operations, l1Only);
        }

        private static String stripOptionPrefix(String name) {
            String result = name;
            while (result.startsWith("-")) {
                result = result.substring(1);
            }
            return result;
        }

        private static int parsePositiveInt(String name, String value) {
            try {
                int parsed = Integer.parseInt(value);
                if (parsed <= 0) {
                    throw new IllegalArgumentException(name + " must be greater than zero");
                }
                return parsed;
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(name + " must be a positive integer");
            }
        }
    }

    private abstract static class Workload {
        final String name;

        Workload(String name) {
            this.name = name;
        }

        abstract Object execute(int operations) throws Exception;
    }

    private static final class WorkloadResult {
        final String name;
        final double[] throughputs;
        int count;

        WorkloadResult(String name, int trials) {
            this.name = name;
            this.throughputs = new double[trials];
        }

        void add(double throughput) {
            throughputs[count++] = throughput;
        }

        void appendJson(StringBuilder json, int operations) {
            double[] sorted = throughputs.clone();
            Arrays.sort(sorted);
            double sum = 0.0d;
            for (double throughput : throughputs) {
                sum += throughput;
            }
            double mean = sum / throughputs.length;
            double median;
            int middle = sorted.length / 2;
            if ((sorted.length & 1) == 0) {
                median = (sorted[middle - 1] + sorted[middle]) / 2.0d;
            } else {
                median = sorted[middle];
            }

            json.append('{');
            json.append("\"workload\":\"").append(name).append("\",");
            json.append("\"operations_per_trial\":").append(operations).append(',');
            json.append("\"trial_throughput_ops_per_second\":[");
            for (int i = 0; i < throughputs.length; i++) {
                if (i != 0) {
                    json.append(',');
                }
                json.append(throughputs[i]);
            }
            json.append("],\"mean_ops_per_second\":").append(mean).append(',');
            json.append("\"median_ops_per_second\":").append(median).append(',');
            json.append("\"min_ops_per_second\":").append(sorted[0]).append(',');
            json.append("\"max_ops_per_second\":").append(sorted[sorted.length - 1]);
            json.append('}');
        }
    }

    private static final class BenchmarkState {
        Path root;
        Cache memoryCache;
        Cache diskReadCache;
        Cache diskAsyncReadCache;
        Cache diskWriteCache;
        BenchmarkRecord record;

        void setup() throws Exception {
            root = Files.createTempDirectory("clorine-performance-");
            try {
                record = new BenchmarkRecord(PAYLOAD_BYTES);
                memoryCache = Clorine.createMemoryOnly(new CacheConfig(MEMORY_CAPACITY_KB, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));

                diskReadCache = createDiskCache("disk-read");
                diskAsyncReadCache = createDiskCache("disk-async-read");
                diskWriteCache = createDiskCache("disk-write");

                memoryCache.put("hot", record);
                memoryCache.put(LONG_MEMORY_KEY, record);

                diskReadCache.put("hot", record);
                diskReadCache.flushAsync().get();
                diskAsyncReadCache.put("hot", record);
                diskAsyncReadCache.flushAsync().get();

                // Confirm both L2 fixtures are readable before any timing begins.
                if (diskReadCache.get("hot", BenchmarkRecord.class) == null) {
                    throw new IllegalStateException("Synchronous L2 read fixture is missing");
                }
                if (diskAsyncReadCache.getAsync("hot", BenchmarkRecord.class).get() == null) {
                    throw new IllegalStateException("Asynchronous L2 read fixture is missing");
                }
            } catch (Exception failure) {
                try {
                    close();
                } catch (Exception cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
                throw failure;
            }
        }

        private Cache createDiskCache(String directoryName) throws IOException {
            Path directory = Files.createDirectory(root.resolve(directoryName));
            return Clorine.create(directory.toFile(), new CacheConfig(1L, DISK_CAPACITY_KB, MAX_PENDING_OPERATIONS));
        }

        void close() throws Exception {
            Exception failure = null;
            Cache[] caches = new Cache[]{memoryCache, diskReadCache, diskAsyncReadCache, diskWriteCache};
            for (Cache cache : caches) {
                if (cache != null) {
                    try {
                        cache.close();
                    } catch (RuntimeException e) {
                        if (failure == null) {
                            failure = e;
                        } else {
                            failure.addSuppressed(e);
                        }
                    }
                }
            }
            if (root != null && Files.exists(root)) {
                try {
                    Files.walkFileTree(root, new SimpleFileVisitor<>() {
                        @Override
                        @NonNull
                        public FileVisitResult visitFile(@NonNull Path file, @NonNull BasicFileAttributes attributes) throws IOException {
                            Files.delete(file);
                            return FileVisitResult.CONTINUE;
                        }

                        @Override
                        @NonNull
                        public FileVisitResult postVisitDirectory(@NonNull Path directory, IOException error) throws IOException {
                            if (error != null) {
                                throw error;
                            }
                            Files.delete(directory);
                            return FileVisitResult.CONTINUE;
                        }
                    });
                } catch (IOException e) {
                    if (failure == null) {
                        failure = e;
                    } else {
                        failure.addSuppressed(e);
                    }
                }
            }
            if (failure != null) {
                throw failure;
            }
        }
    }

    /**
     * Fixed POJO model used identically across all cache workloads.
     */
    public static final class BenchmarkRecord {

        BenchmarkRecord(int payloadBytes) {
            char[] content = new char[payloadBytes];
            Arrays.fill(content, 'x');
            String body = new String(content);
        }


    }
}

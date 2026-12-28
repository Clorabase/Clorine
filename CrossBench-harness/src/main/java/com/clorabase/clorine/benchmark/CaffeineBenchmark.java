package com.clorabase.clorine.benchmark;

import com.clorabase.clorine.codecs.ModelFactory;
import com.clorabase.clorine.codecs.PayloadCodec;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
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

import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Caffeine equivalent of Clorine's {@code memoryRead} workload only.
 *
 * <p>Caffeine is a pure in-memory cache and has no disk tier, so Clorine's
 * diskRead, diskWrite, and mix workloads have no faithful Caffeine equivalent
 * and are deliberately not invented here. The memory workload is configured
 * with exactly Clorine's memory capacity semantics: the {@code cachePreset}
 * byte budget (see {@link CachePresets}) where each entry weighs its
 * Clorine-encoded payload size (1,157 bytes for the 1,024-byte fixture). The
 * 2,048-key working set stays resident except on the small preset, whose
 * 2 MiB budget it overflows.
 *
 * <p>Typed read parity: Clorine's L1 hit path is a typed access
 * ({@code get(key, Class)}), so the Caffeine read is typed as well. The cache
 * stores {@code Object} values and the measured method casts the returned
 * value to {@link BenchmarkRecord} via {@link Class#cast}, so the type check
 * after the cache lookup is covered by the measurement.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class CaffeineBenchmark {
    private static final int KEY_COUNT = 2048;
    private static final int KEY_MASK = KEY_COUNT - 1;

    @State(Scope.Benchmark)
    public static class CacheState {
        @Param({"1024"})
        public int payloadBytes;

        @Param({"medium"})
        public String cachePreset;

        // Values are held as Object: the read path must perform the typed
        // cast itself, so the measurement covers typechecking after the
        // cache lookup (typed-access parity with Clorine's get(key, Class)).
        Cache<String, Object> memory;
        BenchmarkRecord record;
        String[] memoryKeys;

        @Setup(Level.Trial)
        public void setup() {
            record = new BenchmarkRecord(42L, payloadBytes);
            CachePresets preset = CachePresets.resolve(cachePreset);
            int weight = PayloadCodec.measureEncodedSize(
                    record, ModelFactory.metadata(BenchmarkRecord.class));
            memory = Caffeine.newBuilder()
                    .maximumWeight(preset.memoryKb * 1024L)
                    .weigher((String key, Object value) -> weight)
                    .build();
            memoryKeys = createKeys("memory:");
            for (String key : memoryKeys) {
                memory.put(key, record);
            }
            // Eviction here is asynchronous and frequency-based, so even a
            // just-written key is not guaranteed present under an over-capacity
            // preset. Assert the resident size instead: the full working set
            // when it fits, the weight-bound count when it overflows.
            memory.cleanUp();
            long expectedMaximum = Math.min(KEY_COUNT, (preset.memoryKb * 1024L) / weight);
            long resident = memory.estimatedSize();
            if (resident <= 0 || resident > expectedMaximum || resident < expectedMaximum - 16) {
                throw new IllegalStateException("Benchmark fixture is missing");
            }
        }

        private static String[] createKeys(String prefix) {
            String[] keys = new String[KEY_COUNT];
            for (int i = 0; i < keys.length; i++) keys[i] = prefix + i;
            return keys;
        }

        @TearDown(Level.Trial)
        public void teardown() {
            if (memory != null) {
                memory.invalidateAll();
                memory.cleanUp();
            }
        }
    }

    @State(Scope.Thread)
    public static class WorkerState {
        SplittableRandom random;
        int memoryKeyIndex;

        @Setup(Level.Iteration)
        public void setup() {
            long threadId = Thread.currentThread().threadId();
            random = new SplittableRandom(12345L + threadId);
            int workerOffset = (int) (threadId & KEY_MASK);
            memoryKeyIndex = workerOffset;
        }
    }

    /**
     * Distributed L1 hits across a shared 2,048-key memory cache.
     *
     * <p>Typed: the cache returns {@code Object}; {@link Class#cast} performs
     * the type check on the value returned from the cache inside the measured
     * method, mirroring the cost shape of Clorine's typed {@code get(key, Class)}.
     */
    @Benchmark
    public BenchmarkRecord memoryRead(CacheState state, WorkerState worker) {
        String key = state.memoryKeys[worker.memoryKeyIndex++ & KEY_MASK];
        Object value = state.memory.getIfPresent(key);
        return BenchmarkRecord.class.cast(value);
    }
}
package com.clorabase.clorine.benchmark;

import java.util.Locale;

/**
 * Named cache-size presets for the benchmark harness.
 *
 * <p>Capacities are Clorine byte budgets: Clorine uses them directly, Caffeine
 * applies the memory budget through its entry weigher, and Ehcache converts
 * the memory budget to heap entries (budget / Clorine-encoded entry weight,
 * capped to the working set). One preset therefore sizes every library
 * equivalently.
 *
 * <p>Presets: small (2 MiB memory, 128 MiB disk), medium (64 MiB memory,
 * 512 MiB disk), large (256 MiB memory, 1 GiB disk). The 2,048-key working set
 * is ~2.4 MiB, so it fits medium and large but overflows small: on the small
 * preset the memory workloads run over-capacity with evictions.
 */
public final class CachePresets {
    public final long memoryKb;
    public final long diskKb;

    private CachePresets(long memoryKb, long diskKb) {
        this.memoryKb = memoryKb;
        this.diskKb = diskKb;
    }

    public static CachePresets resolve(String name) {
        if (name == null) {
            throw new IllegalArgumentException("Cache preset must be small, medium, or large");
        }
        switch (name.toLowerCase(Locale.ROOT)) {
            case "small":
                return new CachePresets(2L * 1024L, 128L * 1024L);
            case "large":
                return new CachePresets(256L * 1024L, 1024L * 1024L);
            case "medium":
                return new CachePresets(64L * 1024L, 512L * 1024L);
            default:
                throw new IllegalArgumentException(
                        "Unknown cache preset '" + name + "'; expected small, medium, or large");
        }
    }
}

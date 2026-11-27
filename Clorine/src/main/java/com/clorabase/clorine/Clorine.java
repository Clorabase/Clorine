package com.clorabase.clorine;

import java.io.File;

/**
 * Entry point for creating Clorine cache instances.
 */
public final class Clorine {
    private Clorine() {
    }

    public static Cache create(File directory) {
        return create(directory, new CacheConfig());
    }

    public static Cache create(File directory, CacheConfig config) {
        if (directory == null) {
            throw new CacheException("Cache directory must not be null");
        }
        if (config == null) {
            throw new CacheException("ClorineConfig must not be null");
        }
        return new ClorineCache(directory, config);
    }

    /**
     * Creates a memory-only cache using the default configuration.
     * Entries are retained only while they remain in the bounded in-memory LRU cache.
     */
    public static Cache createMemoryOnly() {
        return createMemoryOnly(new CacheConfig());
    }

    /**
     * Creates a memory-only cache. No directory, files, or disk worker are created.
     * Entries larger than the configured memory capacity are rejected.
     *
     * @param config memory capacity and pending-operation configuration
     * @return a thread-safe memory-only cache
     */
    public static Cache createMemoryOnly(CacheConfig config) {
        if (config == null) {
            throw new CacheException("ClorineConfig must not be null");
        }
        return new ClorineCache(config);
    }
}

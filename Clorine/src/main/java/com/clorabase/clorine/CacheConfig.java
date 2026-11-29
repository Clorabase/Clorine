package com.clorabase.clorine;

/**
 * Immutable capacity and executor configuration for a Clorine cache.
 *
 * <p>Capacity bounds are specified directly in kibibytes (KiB).
 */
public record CacheConfig(long maxMemoryKb, long maxDiskKb, int maxPendingOperations) {
    public static final long DEFAULT_MEMORY_CAPACITY_KB = 10;
    public static final long DEFAULT_DISK_CAPACITY_KB = 100;
    public static final int DEFAULT_PENDING_OPERATION_CAPACITY = 1024;

    /**
     * Creates the default configuration (10 KiB memory, 100 KiB disk).
     */
    public CacheConfig() {
        this(DEFAULT_MEMORY_CAPACITY_KB, DEFAULT_DISK_CAPACITY_KB, DEFAULT_PENDING_OPERATION_CAPACITY);
    }

    public CacheConfig(long maxMemoryKb, long maxDiskKb) {
        this(maxMemoryKb, maxDiskKb, DEFAULT_PENDING_OPERATION_CAPACITY);
    }

    public CacheConfig {
        if (maxMemoryKb <= 0L) {
            throw new CacheException("maxMemoryKb must be greater than zero");
        }
        if (maxDiskKb <= 0L) {
            throw new CacheException("maxDiskKb must be greater than zero");
        }
        if (maxPendingOperations <= 0) {
            throw new CacheException("maxPendingOperations must be greater than zero");
        }
    }

    /**
     * Returns the maximum memory capacity converted to bytes.
     */
    public long maxMemoryBytes() {
        return maxMemoryKb * 1024L;
    }

    /**
     * Returns the maximum disk capacity converted to bytes.
     */
    public long maxDiskBytes() {
        return maxDiskKb * 1024L;
    }

    /**
     * Maximum number of queued disk tasks; the running task is additional.
     */
    @Override
    public int maxPendingOperations() {
        return maxPendingOperations;
    }
}

package com.clorabase.clorine;

/**
 * Immutable capacity and executor configuration for a Clorine cache.
 *
 * <p>Capacity bounds are specified in kibibytes (KiB). {@code maxMemoryKb} is a logical
 * encoded-payload budget shared by the resident POJO tier and standalone namespace; it is not a
 * hard limit on total JVM heap consumption. POJO entries are charged by their encoded payload
 * length, and the standalone namespace is charged by its encoded snapshot length. Object headers,
 * references, lookup-index nodes, cache bookkeeping, and temporary allocations are not included.
 * Actual retained heap therefore depends on the value shapes and the runtime's object layout.
 *
 * <p>The pending-operation limit is shared across the ordered POJO and standalone disk workers.
 *
 * @param maxMemoryKb logical encoded-payload budget for resident cache values, in KiB
 * @param maxDiskKb maximum persistent cache-file capacity, in KiB
 * @param maxPendingOperations maximum queued logical disk operations across both worker groups
 */
public record CacheConfig(long maxMemoryKb, long maxDiskKb, int maxPendingOperations) {
    public static final long DEFAULT_MEMORY_CAPACITY_KB = 10;
    public static final long DEFAULT_DISK_CAPACITY_KB = 100;
    public static final int DEFAULT_PENDING_OPERATION_CAPACITY = 1024;

    /**
     * Creates the default configuration (10 KB memory, 100 KB disk).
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
     * Returns the logical encoded-payload budget converted to bytes. This value does not estimate
     * or cap the total heap retained by cached objects and Clorine's in-memory data structures.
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
     * Maximum number of queued logical disk operations across both workers; running tasks are
     * additional.
     */
    @Override
    public int maxPendingOperations() {
        return maxPendingOperations;
    }
}

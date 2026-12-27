package com.clorabase.clorine;

import java.util.concurrent.Future;

/**
 * Thread-safe cache. Instances may be memory-only or disk-backed.
 *
 * <p>Values may be ordinary Java POJOs with a public no-argument constructor, supported
 * standalone values, or {@code Map<String, Object>} instances. POJOs are persisted through
 * cached reflection metadata. Standalone values and maps share one global {@code standalone.clor}
 * file and use an explicit allow-listed binary format.
 */
public interface Cache extends AutoCloseable {
    /**
     * Stores a POJO, supported standalone value, or String-keyed map.
     *
     * <p>For disk-backed caches, returning from this method means that the mutation has been
     * accepted by the bounded persistence queue and published to the in-memory cache. It does
     * not mean that the disk operation has completed. Use {@link #flushAsync()} to wait for
     * previously accepted persistence work to finish.
     */
    void put(String key, Object value);

    /** Returns the value associated with the key, or {@code null} when the key is not present. */
    <T> T get(String key, Class<T> type);

    /**
     * Creates a homogeneous POJO view over this cache. Once created, the backing cache is bound
     * to the exact runtime class for its lifetime; writes through either view must use that class.
     * This allows typed-view memory hits to use an unchecked internal cast without repeating a
     * runtime model-class comparison.
     *
     * <p>Existing resident values and known model associations are validated when the view is
     * created. Persisted entries not yet loaded are decoded against the declared model type. The
     * current field-based payload format does not persist the original Java class name, so legacy
     * entries are checked structurally by the decoder rather than by source-class identity.
     * Standalone values and maps are not supported by this view.
     *
     * @param type concrete POJO model class
     * @return a homogeneous typed view
     */
    default <T> TypedCache<T> typed(Class<T> type) {
        if (this instanceof ClorineCache clorineCache) {
            return clorineCache.typed(type);
        }
        throw new CacheException("TypedCache requires Clorine's native cache implementation");
    }

    /**
     * Retrieves a value asynchronously when disk access is required. Standalone values are
     * returned in an already-completed future because they are held in the global map.
     */
    <T> Future<T> getAsync(String key, Class<T> type);

    void remove(String key);

    void clear();

    /**
     * Completes after previously accepted disk operations have finished and their file updates
     * have been issued. This is an operation-ordering barrier, not a general stable-storage
     * durability guarantee: POJO entry writes do not call {@code FileDescriptor.sync()}, and
     * directory metadata synchronization is platform-dependent.
     */
    Future<Void> flushAsync();

    /**
     * Stops accepting new operations and waits for accepted disk work and active disk readers
     * to finish. Like {@link #flushAsync()}, this does not guarantee that all filesystem data
     * and directory metadata have reached stable storage.
     */
    @Override
    void close();
}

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
    /** Stores a POJO, supported standalone value, or String-keyed map. */
    void put(String key, Object value);

    /** Returns the value associated with the key, or {@code null} when the key is not present. */
    <T> T get(String key, Class<T> type);

    /**
     * Retrieves a value asynchronously when disk access is required. Standalone values are
     * returned in an already-completed future because they are held in the global map.
     */
    <T> Future<T> getAsync(String key, Class<T> type);

    void remove(String key);

    void clear();

    Future<Void> flushAsync();

    @Override
    void close();
}

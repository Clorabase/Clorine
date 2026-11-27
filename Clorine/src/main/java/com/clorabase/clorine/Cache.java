package com.clorabase.clorine;

import java.util.concurrent.Future;

/**
 * Thread-safe cache. Instances may be memory-only or disk-backed.
 *
 * <p>Values are ordinary Java POJOs with a public no-argument constructor. Clorine persists
 * supported non-static, non-transient, non-final fields through cached reflection metadata.
 */
public interface Cache extends AutoCloseable {
    /** Serializes a POJO and stores its object reference in the in-memory tier when it fits. */
    void put(String key, Object value);

    /** Returns the cached POJO, or {@code null} when the key is not present. */
    <T> T get(String key, Class<T> type);

    /** Retrieves a POJO asynchronously when disk access is required. */
    <T> Future<T> getAsync(String key, Class<T> type);

    void remove(String key);

    void clear();

    Future<Void> flushAsync();

    @Override
    void close();
}

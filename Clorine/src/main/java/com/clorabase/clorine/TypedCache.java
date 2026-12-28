package com.clorabase.clorine;

import java.util.concurrent.Future;

/**
 * Homogeneous, type-safe view of a Clorine cache for one concrete POJO model class.
 *
 * <p>The view is created by {@link Cache#typed(Class)}. Its backing cache is bound to the exact
 * model class for the lifetime of the cache, so all writes (including writes through a raw
 * {@link Cache} reference) are checked at insertion. A typed memory hit can therefore avoid a
 * repeated {@code getClass()} comparison. The current persisted payload format is field-based
 * and does not encode the original Java class name; unloaded legacy entries are decoded and
 * checked against the declared type's field schema.
 *
 * <p>This is a view, not an independently owned cache. Calling {@link #close()} closes the
 * underlying cache.
 *
 * @param <T> concrete POJO model type
 */
public final class TypedCache<T> implements AutoCloseable {
    private final ClorineCache cache;
    private final Class<T> type;

    TypedCache(ClorineCache cache, Class<T> type) {
        this.cache = cache;
        this.type = type;
    }

    /** Stores a value of the view's model class. */
    public void put(String key, T value) {
        cache.put(key, value);
    }

    /** Returns the value associated with the key, or {@code null} when absent. */
    public T get(String key) {
        return cache.getTyped(key, type);
    }

    /** Retrieves a value asynchronously when disk access is required. */
    public Future<T> getAsync(String key) {
        return cache.getAsyncTyped(key, type);
    }

    /** Removes the value associated with the key. */
    public void remove(String key) {
        cache.remove(key);
    }

    /** Removes all values from the backing cache. */
    public void clear() {
        cache.clear();
    }

    /** Completes after previously accepted persistence work has finished. */
    public Future<Void> flushAsync() {
        return cache.flushAsync();
    }

    /** Returns the model class bound to this view. */
    public Class<T> type() {
        return type;
    }

    /** Closes the underlying cache. */
    @Override
    public void close() {
        cache.close();
    }
}

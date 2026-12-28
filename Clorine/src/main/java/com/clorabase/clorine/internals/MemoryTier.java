package com.clorabase.clorine.internals;

import com.clorabase.clorine.CacheException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Concurrent lookup tier with approximate CLOCK eviction.
 *
 * <p>Readers perform a concurrent-map lookup and, once memory utilization reaches half of the
 * configured capacity, set an entry's volatile reference bit on its first read since the last
 * CLOCK sweep. Before that threshold, each entry receives an insertion sequence; intrusive CLOCK
 * links are created only when recency tracking activates. The writer radix-sorts a live-entry
 * snapshot by sequence to build the ring, preserving FIFO order without maintaining a list on each
 * write.
 * Once enabled, tracking remains active until clear(). Writer mutations are serialized by
 * ClorineCache.lock.
 */
public final class MemoryTier {
    private final ConcurrentHashMap<String, Entry> entries =
            new ConcurrentHashMap<String, Entry>();
    // Writer-only state is accessed while holding ClorineCache.lock.
    private final WriterState writerState;
    // Published to lock-free readers only after the CLOCK ring has been constructed.
    private volatile boolean recencyTrackingEnabled;

    public MemoryTier(long maxBytes) {
        this.writerState = new WriterState(maxBytes);
    }

    /**
     * Returns an entry and records an approximate access when recency tracking is active.
     * Use peek() plus recordAccess() when the caller must validate the hit before touching it.
     */
    public Entry get(String key) {
        Entry entry = entries.get(key);
        recordAccess(entry);
        return entry;
    }

    /** Returns an entry without changing its CLOCK reference bit. */
    public Entry peek(String key) {
        return entries.get(key);
    }

    /**
     * Records a successful access without an atomic read-modify-write. A volatile read followed
     * by a volatile store is sufficient: concurrent readers only set the same bit, and eviction
     * treats accesses overlapping a sweep as best-effort.
     */
    public void recordAccess(Entry entry) {
        if (entry != null && recencyTrackingEnabled && !entry.referenced) {
            entry.referenced = true;
        }
    }

    public boolean containsKey(String key) {
        return entries.containsKey(key);
    }

    /**
     * Returns the first resident value class that differs from the supplied class, or null when
     * every live entry has the expected exact runtime class. The caller must coordinate this
     * inspection with cache mutations.
     */
    public Class<?> firstValueTypeMismatch(Class<?> expectedType) {
        for (Entry entry : entries.values()) {
            Class<?> actualType = entry.value.getClass();
            if (actualType != expectedType) {
                return actualType;
            }
        }
        return null;
    }

    /**
     * Inserts or replaces an entry. The returned keys were evicted in FIFO/CLOCK order so
     * ClorineCache can reconcile associated per-key state while holding its state lock.
     */
    public List<String> putValue(String key, Object value, long weight) {
        return putValueInternal(key, value, weight, null, true);
    }

    /**
     * Inserts or replaces an entry and reports evicted keys without allocating a result list.
     * The callback, when present, runs synchronously as part of the mutation.
     */
    public void putValue(String key, Object value, long weight, Consumer<String> onEvicted) {
        putValueInternal(key, value, weight, onEvicted, false);
    }

    private List<String> putValueInternal(String key, Object value, long weight,
                                          Consumer<String> onEvicted, boolean collectEvicted) {
        if (weight > writerState.maxBytes) {
            removeEntry(key);
            return Collections.emptyList();
        }

        Entry existing = entries.get(key);
        if (existing != null && existing.value.getClass() != value.getClass()) {
            throw new CacheException("Cache key is already associated with model class "
                    + existing.value.getClass().getName());
        }

        long weightDelta = weight - (existing == null ? 0L : existing.weight);
        if (existing != null) {
            existing.invalidate();
            if (recencyTrackingEnabled) {
                removeFromClock(existing);
            }
            // Before activation, the replacement receives a fresh insertion sequence. The old
            // entry is no longer referenced by any ordering structure.
        }

        int insertionOrder = recencyTrackingEnabled ? 0 : nextInsertionOrder();
        Entry replacement = new Entry(key, value, weight, insertionOrder);
        if (recencyTrackingEnabled) {
            // Link before publishing through the map, so a concurrent reader can never observe an
            // entry that is absent from the writer-maintained CLOCK ring.
            appendToClock(replacement);
        }
        entries.put(key, replacement);
        if (weightDelta != 0L) {
            writerState.usedBytes += weightDelta;
        }
        enableRecencyTrackingIfNeeded();

        // Keep the new entry out of this eviction pass. It is already linked and visible,
        // but a put must never evict the value it is currently installing.
        return evictToCapacity(replacement, onEvicted, collectEvicted);
    }

    /**
     * Reserves part of the memory budget for another always-resident cache structure.
     * Callers must coordinate this mutation with normal writes using their state lock.
     */
    public List<String> setMaxBytes(long maxBytes) {
        return setMaxBytesInternal(maxBytes, null, true);
    }

    /**
     * Changes the memory capacity and reports evicted keys without allocating a result list.
     * The callback, when present, runs synchronously as part of the mutation.
     */
    public void setMaxBytes(long maxBytes, Consumer<String> onEvicted) {
        setMaxBytesInternal(maxBytes, onEvicted, false);
    }

    private List<String> setMaxBytesInternal(long maxBytes, Consumer<String> onEvicted,
                                             boolean collectEvicted) {
        if (maxBytes < 0L) {
            throw new CacheException("Memory tier capacity must not be negative");
        }
        writerState.maxBytes = maxBytes;
        enableRecencyTrackingIfNeeded();
        return evictToCapacity(null, onEvicted, collectEvicted);
    }

    /**
     * Enables reference-bit recording at 50% occupancy. Materialize the CLOCK ring from a
     * sequence-sorted map snapshot before publishing the enabled flag, so readers never observe a
     * partially initialized list and removed/replaced entries are naturally excluded.
     */
    private void enableRecencyTrackingIfNeeded() {
        if (recencyTrackingEnabled) {
            return;
        }
        long maxBytes = writerState.maxBytes;
        if (maxBytes <= 0L) {
            return;
        }
        long threshold = (maxBytes >>> 1) + (maxBytes & 1L);
        if (writerState.usedBytes < threshold) {
            return;
        }

        Entry[] insertionOrder = insertionOrderedSnapshot();
        for (Entry entry : insertionOrder) {
            appendToClock(entry);
            entry.insertionOrder = 0;
        }
        writerState.nextInsertionOrder = 0;
        recencyTrackingEnabled = true;
    }

    public long maxBytes() {
        return writerState.maxBytes;
    }

    private List<String> evictToCapacity(Entry excludedEntry, Consumer<String> onEvicted,
                                         boolean collectEvicted) {
        if (writerState.usedBytes <= writerState.maxBytes) {
            return Collections.emptyList();
        }
        return recencyTrackingEnabled
                ? evictClockToCapacity(excludedEntry, onEvicted, collectEvicted)
                : evictFifoToCapacity(excludedEntry, onEvicted, collectEvicted);
    }

    /** Evicts using CLOCK once the intrusive ring has been activated. */
    private List<String> evictClockToCapacity(Entry excludedEntry, Consumer<String> onEvicted,
                                              boolean collectEvicted) {
        List<String> evictedKeys = null;
        while (writerState.usedBytes > writerState.maxBytes) {
            Entry candidate = writerState.clockHand;
            if (candidate == null) {
                throw new IllegalStateException("CLOCK ring is empty while memory is over capacity");
            }

            if (candidate == excludedEntry) {
                // The newly inserted entry is the only node that may not be selected by this put.
                if (candidate.next == candidate) {
                    throw new IllegalStateException("New CLOCK entry is the only over-capacity entry");
                }
                writerState.clockHand = candidate.next;
                continue;
            }

            if (candidate.referenced) {
                // Second chance: clear the bit and let the hand inspect the remaining entries.
                candidate.referenced = false;
                writerState.clockHand = candidate.next;
                continue;
            }

            String candidateKey = candidate.key;
            writerState.clockHand = candidate.next;
            if (entries.remove(candidateKey, candidate)) {
                candidate.invalidate();
                removeFromClock(candidate);
                writerState.usedBytes -= candidate.weight;
                onEvicted(onEvicted, candidateKey);
                if (collectEvicted) {
                    if (evictedKeys == null) {
                        evictedKeys = new ArrayList<String>();
                    }
                    evictedKeys.add(candidateKey);
                }
            } else {
                // Mutations are serialized by the cache state lock. This is defensive cleanup
                // for a stale node should MemoryTier ever be used outside that contract.
                candidate.invalidate();
                removeFromClock(candidate);
            }
        }
        return evictedKeys == null ? Collections.<String>emptyList() : evictedKeys;
    }

    /** Evicts oldest live entries before CLOCK activation, using one ordered snapshot. */
    private List<String> evictFifoToCapacity(Entry excludedEntry, Consumer<String> onEvicted,
                                             boolean collectEvicted) {
        Entry[] insertionOrder = insertionOrderedSnapshot();
        List<String> evictedKeys = null;
        for (Entry candidate : insertionOrder) {
            if (writerState.usedBytes <= writerState.maxBytes) {
                break;
            }
            if (candidate == excludedEntry) {
                continue;
            }
            if (!entries.remove(candidate.key, candidate)) {
                continue;
            }

            candidate.invalidate();
            writerState.usedBytes -= candidate.weight;
            onEvicted(onEvicted, candidate.key);
            if (collectEvicted) {
                if (evictedKeys == null) {
                    evictedKeys = new ArrayList<String>();
                }
                evictedKeys.add(candidate.key);
            }
        }
        if (writerState.usedBytes > writerState.maxBytes) {
            throw new IllegalStateException("FIFO eviction could not restore the memory capacity");
        }
        return evictedKeys == null ? Collections.<String>emptyList() : evictedKeys;
    }

    private static void onEvicted(Consumer<String> callback, String key) {
        if (callback != null) {
            callback.accept(key);
        }
    }

    /**
     * Returns live entries in insertion order. The integer sequence is sorted with four stable
     * byte-wise radix passes, making the snapshot O(N) with bounded auxiliary storage. This is
     * built only when FIFO eviction is needed or when the 50% threshold activates CLOCK; ordinary
     * low-occupancy writes update only the entry's scalar insertion sequence.
     */
    private Entry[] insertionOrderedSnapshot() {
        Entry[] ordered = entries.values().toArray(new Entry[0]);
        radixSortByInsertionOrder(ordered);
        return ordered;
    }

    /**
     * Stable LSD radix sort for non-negative insertion sequences. Sequences never wrap: the
     * writer rebases them before Integer.MAX_VALUE, so unsigned byte extraction preserves their
     * natural integer order. Four passes return the sorted references to the original array.
     */
    private static void radixSortByInsertionOrder(Entry[] entries) {
        if (entries.length < 2) {
            return;
        }

        Entry[] buffer = new Entry[entries.length];
        int[] counts = new int[1 << Byte.SIZE];
        Entry[] source = entries;
        Entry[] destination = buffer;

        for (int shift = 0; shift < Integer.SIZE; shift += Byte.SIZE) {
            Arrays.fill(counts, 0);
            for (Entry entry : source) {
                int bucket = (entry.insertionOrder >>> shift) & 0xFF;
                counts[bucket]++;
            }

            int offset = 0;
            for (int bucket = 0; bucket < counts.length; bucket++) {
                int count = counts[bucket];
                counts[bucket] = offset + count;
                offset += count;
            }

            for (int index = source.length - 1; index >= 0; index--) {
                Entry entry = source[index];
                int bucket = (entry.insertionOrder >>> shift) & 0xFF;
                destination[--counts[bucket]] = entry;
            }

            Entry[] swap = source;
            source = destination;
            destination = swap;
        }
    }

    private int nextInsertionOrder() {
        if (writerState.nextInsertionOrder == Integer.MAX_VALUE) {
            // Keep ordering valid rather than allowing signed wrap. Rebase only after more than
            // two billion pre-activation inserts in one clear cycle.
            Entry[] ordered = insertionOrderedSnapshot();
            int sequence = 0;
            for (Entry entry : ordered) {
                entry.insertionOrder = ++sequence;
            }
            writerState.nextInsertionOrder = sequence;
        }
        return ++writerState.nextInsertionOrder;
    }

    public void removeEntry(String key) {
        // Cache mutations are serialized by ClorineCache.lock, so one remove lookup is enough.
        Entry existing = entries.remove(key);
        if (existing != null) {
            existing.invalidate();
            if (recencyTrackingEnabled) {
                removeFromClock(existing);
            }
            writerState.usedBytes -= existing.weight;
        }
    }

    public void clear() {
        // Disable reader touches before detaching the old ring. Readers that already
        // captured an old Entry may finish marking it, but that detached object cannot affect the
        // new occupancy cycle.
        recencyTrackingEnabled = false;
        Entry[] previousEntries = entries.values().toArray(new Entry[0]);
        entries.clear();
        for (Entry entry : previousEntries) {
            entry.invalidate();
            entry.referenced = false;
            entry.previous = null;
            entry.next = null;
        }
        writerState.clockHand = null;
        writerState.nextInsertionOrder = 0;
        writerState.usedBytes = 0L;
    }

    /** Appends an entry at the tail immediately before the current CLOCK hand. */
    private void appendToClock(Entry entry) {
        Entry hand = writerState.clockHand;
        if (hand == null) {
            entry.previous = entry;
            entry.next = entry;
            writerState.clockHand = entry;
            return;
        }

        Entry tail = hand.previous;
        entry.previous = tail;
        entry.next = hand;
        tail.next = entry;
        hand.previous = entry;
    }

    /** Unlinks an entry; callers serialize all list mutations with the cache state lock. */
    private void removeFromClock(Entry entry) {
        Entry previous = entry.previous;
        Entry next = entry.next;
        if (previous == null || next == null) {
            return;
        }

        if (next == entry) {
            writerState.clockHand = null;
        } else {
            previous.next = next;
            next.previous = previous;
            if (writerState.clockHand == entry) {
                writerState.clockHand = next;
            }
        }
        entry.previous = null;
        entry.next = null;
        entry.referenced = false;
    }

    /**
     * Padded holder for writer-only mutable state. This keeps capacity accounting and the CLOCK
     * hand away from the frequently read MemoryTier references. Object placement and cache-line
     * alignment remain JVM implementation details.
     */
    private static final class WriterState {
        @SuppressWarnings("unused")
        private long p0, p1, p2, p3, p4, p5, p6, p7;
        @SuppressWarnings("unused")
        private long p8, p9, p10, p11, p12, p13, p14, p15;

        // Capacity is volatile for lock-free read-side eligibility checks; other fields are
        // mutated only while holding ClorineCache.lock.
        private volatile long maxBytes;
        private long usedBytes;
        private int nextInsertionOrder;
        private Entry clockHand;

        @SuppressWarnings("unused")
        private long p16, p17, p18, p19, p20, p21, p22, p23;
        @SuppressWarnings("unused")
        private long p24, p25, p26, p27, p28, p29, p30, p31;

        WriterState(long maxBytes) {
            this.maxBytes = maxBytes;
        }
    }

    public static final class Entry {
        private final String key;
        public final Object value;
        /** Encoded payload byte weight used for L1 capacity accounting, not retained heap size. */
        public final long weight;
        // Used only before CLOCK activation to recover FIFO order from a map snapshot.
        private int insertionOrder;
        // Readers only set this bit; the single writer clears it while advancing the CLOCK hand.
        private volatile boolean referenced;
        // Validity is observed by lock-free readers, so it remains volatile.
        private volatile boolean valid = true;
        // Intrusive links are populated only after activation and mutated under ClorineCache.lock.
        private Entry previous;
        private Entry next;

        private Entry(String key, Object value, long weight, int insertionOrder) {
            this.key = key;
            this.value = value;
            this.weight = weight;
            this.insertionOrder = insertionOrder;
        }

        public boolean isValid() {
            return valid;
        }

        public void invalidate() {
            valid = false;
        }
    }
}

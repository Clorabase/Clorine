package com.clorabase.clorine.internals;

import com.clorabase.clorine.CacheException;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/**
 * Concurrent lookup tier with approximate LRU eviction.
 *
 * <p>Reads use the concurrent map and update approximate recency without acquiring
 * state lock. Repeated hits to the most recently touched entry avoid writing any
 * recency state. Mutations and byte accounting are coordinated by CacheImpl's state lock.
 * Eviction refills a bounded candidate window only when its verified candidates are exhausted.
 * Recency is deliberately approximate: racing reads may publish duplicate
 * or out-of-order ticks, but lookup and value visibility remain safe.
 */
public final class MemoryTier {
    private static final int EVICTION_WINDOW_SIZE = 128;
    private static final Comparator<EvictionCandidate> OLDEST_FIRST = new Comparator<EvictionCandidate>() {
        @Override
        public int compare(EvictionCandidate left, EvictionCandidate right) {
            return Long.compare(left.capturedAccess, right.capturedAccess);
        }
    };
    private static final Comparator<EvictionCandidate> NEWEST_FIRST = new Comparator<EvictionCandidate>() {
        @Override
        public int compare(EvictionCandidate left, EvictionCandidate right) {
            return Long.compare(right.capturedAccess, left.capturedAccess);
        }
    };
    private static final AtomicLongFieldUpdater<MemoryTier> ACCESS_CLOCK_UPDATER = AtomicLongFieldUpdater.newUpdater(MemoryTier.class, "accessClock");
    private static final AtomicReferenceFieldUpdater<MemoryTier, Entry> LAST_TOUCHED_UPDATER = AtomicReferenceFieldUpdater.newUpdater(MemoryTier.class, Entry.class, "lastTouched");
    private static final AtomicLongFieldUpdater<Entry> LAST_ACCESS_UPDATER = AtomicLongFieldUpdater.newUpdater(Entry.class, "lastAccess");

    private final ConcurrentHashMap<String, Entry> entries = new ConcurrentHashMap<String, Entry>();
    private long maxBytes;
    // Candidate queue is mutated only while holding CacheImpl.lock. The window normally
    // contains 128 entries and expands when a single write needs a larger eviction batch.
    private final ArrayDeque<EvictionCandidate> evictionWindow = new ArrayDeque<EvictionCandidate>();
    // Mutated only while holding CacheImpl.lock.
    private long usedBytes;

    // Access ticks are approximate under concurrent reads; only the current hottest entry is
    // retained here so repeated hits to that entry do not write to its cache line.
    private volatile long accessClock;
    private volatile Entry lastTouched;

    public MemoryTier(long maxBytes) {
        this.maxBytes = maxBytes;
    }

    /**
     * Returns and touches an entry without acquiring the cache-wide state lock.
     */
    public Entry get(String key) {
        Entry entry = entries.get(key);
        if (entry != null && lastTouched != entry) {
            touchEntry(entry);
        }
        return entry;
    }

    public boolean containsKey(String key) {
        return entries.containsKey(key);
    }

    /**
     * Inserts or replaces an entry. The returned keys were evicted in oldest-observed-access
     * order so CacheImpl can reconcile associated per-key state while holding its state lock.
     */
    public List<String> putValue(String key, Object value, long weight) {
        if (weight > maxBytes) {
            removeEntry(key);
            return Collections.emptyList();
        }

        Entry existing = entries.get(key);
        if (existing != null && existing.value.getClass() != value.getClass()) {
            throw new CacheException("Cache key is already associated with model class " + existing.value.getClass().getName());
        }

        Entry replacement = new Entry(value, weight, nextAccessTick());
        entries.put(key, replacement);
        // The replacement already carries its insertion access tick. Publishing it directly
        // avoids a CAS on every put and keeps an immediate read on the no-write hot path.
        LAST_TOUCHED_UPDATER.lazySet(this, replacement);

        // A racing reader can publish an older access tick after a newer one. If the new entry
        // is not newer than the cached window's cutoff, discard that window so it cannot hide
        // an entry that should now sort ahead of the cached candidates.
        EvictionCandidate windowCutoff = evictionWindow.peekLast();
        if (windowCutoff != null && replacement.lastAccess <= windowCutoff.capturedAccess) {
            evictionWindow.clear();
        }
        if (existing != null) {
            existing.invalidate();
            clearLastTouched(existing);
            // Preserve the remaining oldest-first prefix while dropping only the stale entry.
            removeFromEvictionWindow(existing);
        }
        usedBytes += weight - (existing == null ? 0L : existing.weight);

        return evictToCapacity();
    }

    /**
     * Reserves part of the memory budget for another always-resident cache structure.
     * Callers must coordinate this mutation with normal writes using their state lock.
     */
    public List<String> setMaxBytes(long maxBytes) {
        if (maxBytes < 0L) {
            throw new CacheException("Memory tier capacity must not be negative");
        }
        this.maxBytes = maxBytes;
        return evictToCapacity();
    }

    public long maxBytes() {
        return maxBytes;
    }

    private List<String> evictToCapacity() {
        if (usedBytes <= maxBytes) {
            return Collections.emptyList();
        }
        List<String> evictedKeys = new ArrayList<String>();
        while (usedBytes > maxBytes) {
            EvictionCandidate candidate = pollValidCandidate();
            if (candidate == null) {
                refillEvictionWindow(usedBytes - maxBytes);
                candidate = pollValidCandidate();
                if (candidate == null) {
                    // Defensive only: accounting and map contents are expected to agree under
                    // the writer lock. Do not spin forever if an invariant is broken.
                    break;
                }
            }

            if (entries.remove(candidate.key, candidate.entry)) {
                candidate.entry.invalidate();
                clearLastTouched(candidate.entry);
                evictedKeys.add(candidate.key);
                usedBytes -= candidate.entry.weight;
            }
        }
        return evictedKeys;
    }

    public void removeEntry(String key) {
        Entry existing = entries.get(key);
        if (existing != null && entries.remove(key, existing)) {
            existing.invalidate();
            clearLastTouched(existing);
            removeFromEvictionWindow(existing);
            usedBytes -= existing.weight;
        }
    }

    public void clear() {
        Entry[] previousEntries = entries.values().toArray(new Entry[0]);
        entries.clear();
        evictionWindow.clear();
        for (Entry entry : previousEntries) {
            entry.invalidate();
        }
        LAST_TOUCHED_UPDATER.lazySet(this, null);
        usedBytes = 0L;
    }

    /**
     * Returns the next unchanged candidate from the previously scanned oldest-entry window.
     */
    private EvictionCandidate pollValidCandidate() {
        while (!evictionWindow.isEmpty()) {
            EvictionCandidate candidate = evictionWindow.pollFirst();
            if (candidate.entry.isValid() && candidate.entry.lastAccess == candidate.capturedAccess && entries.get(candidate.key) == candidate.entry) {
                return candidate;
            }
        }
        return null;
    }

    /**
     * Scans the map once and retains the oldest candidates in a max-heap. The window keeps at
     * least 128 candidates and expands only until their combined weight covers this eviction.
     * If any candidate is touched after the scan, pollValidCandidate rejects it; a later refill
     * then reconstructs the oldest window from the current map state.
     */
    private void refillEvictionWindow(long requiredBytes) {
        evictionWindow.clear();
        PriorityQueue<EvictionCandidate> newestFirst = new PriorityQueue<EvictionCandidate>(EVICTION_WINDOW_SIZE, NEWEST_FIRST);
        long selectedBytes = 0L;

        for (Map.Entry<String, Entry> mapEntry : entries.entrySet()) {
            Entry entry = mapEntry.getValue();
            long access = entry.lastAccess;
            if (newestFirst.size() < EVICTION_WINDOW_SIZE || selectedBytes < requiredBytes) {
                newestFirst.add(new EvictionCandidate(mapEntry.getKey(), entry, access));
                selectedBytes = safeAdd(selectedBytes, entry.weight);
                while (newestFirst.size() > EVICTION_WINDOW_SIZE && selectedBytes - newestFirst.peek().entry.weight >= requiredBytes) {
                    selectedBytes -= newestFirst.poll().entry.weight;
                }
            } else if (access < newestFirst.peek().capturedAccess) {
                newestFirst.add(new EvictionCandidate(mapEntry.getKey(), entry, access));
                selectedBytes = safeAdd(selectedBytes, entry.weight);
                while (newestFirst.size() > EVICTION_WINDOW_SIZE && selectedBytes - newestFirst.peek().entry.weight >= requiredBytes) {
                    selectedBytes -= newestFirst.poll().entry.weight;
                }
            }
        }

        List<EvictionCandidate> ordered = new ArrayList<EvictionCandidate>(newestFirst);
        ordered.sort(OLDEST_FIRST);
        evictionWindow.addAll(ordered);
    }

    private static long safeAdd(long first, long second) {
        if (second > 0L && Long.MAX_VALUE - first < second) {
            return Long.MAX_VALUE;
        }
        return first + second;
    }

    private void touchEntry(Entry entry) {
        // Access ticks are intentionally approximate. A racing reader may publish the same
        // tick as another reader, or publish lastTouched out of order; neither affects value
        // visibility or cache consistency.
        long next = accessClock + 1L;
        ACCESS_CLOCK_UPDATER.lazySet(this, next);
        LAST_ACCESS_UPDATER.lazySet(entry, next);
        LAST_TOUCHED_UPDATER.lazySet(this, entry);

        // A lock-free reader can still be touching an entry concurrently removed or evicted
        // under CacheImpl.lock. Do not let that race retain the invalid entry in lastTouched.
        if (!entry.isValid()) {
            LAST_TOUCHED_UPDATER.compareAndSet(this, entry, null);
        }
    }

    private long nextAccessTick() {
        long next = accessClock + 1L;
        ACCESS_CLOCK_UPDATER.lazySet(this, next);
        return next;
    }

    private void clearLastTouched(Entry entry) {
        // Most removals do not target the current shortcut. Avoid an unnecessary CAS barrier.
        if (lastTouched == entry) {
            LAST_TOUCHED_UPDATER.compareAndSet(this, entry, null);
        }
    }

    /**
     * Removes a stale entry without invalidating unrelated cached eviction candidates.
     */
    private void removeFromEvictionWindow(Entry target) {
        if (target == null || evictionWindow.isEmpty()) {
            return;
        }
        Iterator<EvictionCandidate> iterator = evictionWindow.iterator();
        while (iterator.hasNext()) {
            if (iterator.next().entry == target) {
                iterator.remove();
                return;
            }
        }
    }

    private static final class EvictionCandidate {
        final String key;
        final Entry entry;
        final long capturedAccess;

        EvictionCandidate(String key, Entry entry, long capturedAccess) {
            this.key = key;
            this.entry = entry;
            this.capturedAccess = capturedAccess;
        }
    }

    public static final class Entry {
        public final Object value;
        public final long weight;
        public volatile long lastAccess;
        public volatile boolean valid = true;

        public Entry(Object value, long weight, long initialAccess) {
            this.value = value;
            this.weight = weight;
            this.lastAccess = initialAccess;
        }

        public boolean isValid() {
            return valid;
        }

        public void invalidate() {
            valid = false;
        }
    }
}

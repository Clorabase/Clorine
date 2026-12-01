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

/**
 * Concurrent lookup tier with approximate LRU eviction.
 *
 * <p>Reads use the concurrent map and update approximate recency without acquiring
 * the cache state lock. Each entry is promoted at most once per write epoch, so readers
 * do not contend on a shared access clock or last-touched pointer. Mutations and byte
 * accounting are coordinated by ClorineCache's state lock.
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
    private static final AtomicLongFieldUpdater<Entry> LAST_ACCESS_UPDATER = AtomicLongFieldUpdater.newUpdater(Entry.class, "lastAccess");

    private final ConcurrentHashMap<String, Entry> entries = new ConcurrentHashMap<String, Entry>();
    private long maxBytes;
    // Candidate queue is mutated only while holding ClorineCache.lock. The window normally
    // contains 128 entries and expands when a single write needs a larger eviction batch.
    private final ArrayDeque<EvictionCandidate> evictionWindow = new ArrayDeque<EvictionCandidate>();
    // Mutated only while holding ClorineCache.lock.
    private long usedBytes;

    // Only writers advance the epoch. Reads publish at most one recency tick per entry
    // per write epoch, avoiding a shared MemoryTier write on the read path.
    private final PaddedEpoch epoch = new PaddedEpoch();

    public MemoryTier(long maxBytes) {
        this.maxBytes = maxBytes;
    }

    /**
     * Returns an entry and promotes it at most once in the current write epoch,
     * without acquiring the cache-wide state lock.
     */
    public Entry get(String key) {
        Entry entry = entries.get(key);
        if (entry != null) {
            long targetTick = epoch.writeEpoch + 1L;
            if (entry.lastAccess < targetTick) {
                LAST_ACCESS_UPDATER.lazySet(entry, targetTick);
            }
        }
        return entry;
    }

    public boolean containsKey(String key) {
        return entries.containsKey(key);
    }

    /**
     * Inserts or replaces an entry. The returned keys were evicted in oldest-observed-access
     * order so ClorineCache can reconcile associated per-key state while holding its state lock.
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

        Entry replacement = new Entry(value, weight, epoch.advance());
        entries.put(key, replacement);

        // A racing reader can publish an older access tick after a newer one. If the new entry
        // is not newer than the cached window's cutoff, discard that window so it cannot hide
        // an entry that should now sort ahead of the cached candidates.
        EvictionCandidate windowCutoff = evictionWindow.peekLast();
        if (windowCutoff != null && replacement.lastAccess <= windowCutoff.capturedAccess) {
            evictionWindow.clear();
        }
        if (existing != null) {
            existing.invalidate();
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
                evictedKeys.add(candidate.key);
                usedBytes -= candidate.entry.weight;
            }
        }
        return evictedKeys;
    }

    public void removeEntry(String key) {
        // Cache mutations are serialized by ClorineCache.lock, so one remove lookup is enough.
        Entry existing = entries.remove(key);
        if (existing != null) {
            existing.invalidate();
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

    /**
     * Separates the writer-only epoch from the frequently read MemoryTier fields.
     * The padding also reduces adjacent-line interference from nearby heap fields.
     */
    private static final class PaddedEpoch {
        @SuppressWarnings("unused")
        private long p0, p1, p2, p3, p4, p5, p6, p7;
        @SuppressWarnings("unused")
        private long p8, p9, p10, p11, p12, p13, p14, p15;

        private volatile long writeEpoch;

        @SuppressWarnings("unused")
        private long p16, p17, p18, p19, p20, p21, p22, p23;
        @SuppressWarnings("unused")
        private long p24, p25, p26, p27, p28, p29, p30, p31;

        long advance() {
            long next = writeEpoch + 2L;
            writeEpoch = next;
            return next;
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

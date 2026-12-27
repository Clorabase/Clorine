package com.clorabase.clorine.internals;

import com.clorabase.clorine.CacheException;
import com.clorabase.clorine.codecs.PayloadCodec;
import com.clorabase.clorine.codecs.StandaloneCodec;
import com.clorabase.clorine.codecs.Utf8Codec;

import java.io.IOException;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Manages the always-resident standalone value namespace, including copy-on-write snapshot
 * isolation, pending removal transitions, and optional atomic persistence via {@link StandaloneFile}.
 *
 * <p>Mirrors {@link MemoryTier} by keeping all standalone state and snapshot internals grouped
 * inside one cohesive class rather than bloating {@code ClorineCache}.
 */
public final class StandaloneTier {
    /**
     * Conservative crossover observed for small fixed-size patches on local SSD storage.
     */
    private static final int IN_PLACE_PATCH_MIN_PAYLOAD_BYTES = StandaloneCodec.INDEXED_SNAPSHOT_MIN_BYTES;
    /**
     * Avoids journaling a large value when the saved snapshot bytes would be too small.
     */
    private static final int IN_PLACE_PATCH_MAX_VALUE_DIVISOR = 8;
    private static final Object STANDALONE_REMOVED = new Object();
    /**
     * Small namespaces retain the cheaper one-time map copy; large namespaces use sparse undo records.
     */
    private static final int STANDALONE_SNAPSHOT_COPY_THRESHOLD = 1024;

    /**
     * Callbacks into the owning cache for lifecycle checks, POJO conflict detection, and shared
     * memory-budget updates. Implemented once per cache instance to avoid per-call allocations.
     */
    public interface Host {
        void ensureOpen();

        void ensureHomogeneousValueType(Class<?> valueClass);

        void rejectPojoKeyConflict(String key);

        boolean hasPojoForStandaloneLookup(String key);

        boolean mayHaveUntrackedPojoFiles();

        boolean pojoFileExists(String key);

        void updateMemoryCapacityLocked(long capacityBytes);
    }

    /**
     * A pinned snapshot records only the first pre-mutation value for each changed key.
     */
    private static final class StandaloneUndoLayer {
        final long version;
        final ConcurrentHashMap<String, Object> baseValues;
        final boolean copyOnWriteEligible;
        /**
         * Published when this layer's base can no longer be modified.
         */
        volatile boolean frozen;
        /**
         * Published before the first live-base mutation; keeps the common unmutated read path lock-free.
         */
        volatile int mutated;
        /**
         * Lazily allocated dirty-stripe markers after the first live-base mutation.
         */
        volatile AtomicIntegerArray mutatedStripes;
        final Map<String, Object>[] previousByStripe;

        @SuppressWarnings("unchecked")
        StandaloneUndoLayer(long version, ConcurrentHashMap<String, Object> baseValues,
                            boolean copyOnWriteEligible, int stripeCount) {
            this.version = version;
            this.baseValues = baseValues;
            this.copyOnWriteEligible = copyOnWriteEligible;
            this.previousByStripe = (Map<String, Object>[]) new Map<?, ?>[stripeCount];
        }
    }

    /**
     * One live namespace generation. Snapshot layers are added and removed under the cache lock.
     */
    private static final class StandaloneNamespace {
        volatile ConcurrentHashMap<String, Object> values;
        final List<StandaloneUndoLayer> activeSnapshots = new ArrayList<>();
        /**
         * Only snapshots whose base is still the live map require undo logging or a COW freeze.
         */
        final List<StandaloneUndoLayer> liveBaseSnapshots = new ArrayList<>();
        final Set<String> tombstones = ConcurrentHashMap.newKeySet();
        int entryCount;

        StandaloneNamespace(ConcurrentHashMap<String, Object> values, int entryCount) {
            this.values = values;
            this.entryCount = entryCount;
        }
    }

    /**
     * Lazy snapshot identity assigned after queue acceptance and before the cache lock is released.
     * The holder is also the task's snapshot supplier and completion callback: a queued snapshot
     * task folded in place keeps the same holder, so its version advances to the newest accepted
     * mutation and its completion reports the version that was actually pinned and serialized.
     */
    private final class StandaloneSnapshotHolder
            implements Supplier<Map<String, Object>>, Consumer<Map<String, StandaloneCodec.EncodedValueRange>> {
        final StandaloneNamespace namespace;
        /**
         * Guarded by the cache state lock; advanced only after a folded mutation is accepted.
         */
        long version;
        /**
         * Version pinned for serialization; written by the worker pin, read by its completion.
         */
        private long pinnedVersion;
        StandaloneSnapshotView snapshotView;

        StandaloneSnapshotHolder(StandaloneNamespace namespace, long version) {
            this.namespace = namespace;
            this.version = version;
        }

        @Override
        public Map<String, Object> get() {
            Map<String, Object> view = pinSnapshotLocked(this);
            pinnedVersion = version;
            return view;
        }

        @Override
        public void accept(Map<String, StandaloneCodec.EncodedValueRange> valueRanges) {
            snapshotPersisted(pinnedVersion, valueRanges);
        }
    }

    /**
     * Immutable map view backed by a frozen base map or a sparse undo layer for a live base.
     */
    private static final class StandaloneSnapshotView extends AbstractMap<String, Object>
            implements StandaloneCodec.SnapshotMapView {
        final StandaloneNamespace namespace;
        final StandaloneUndoLayer undoLayer;
        final int entryCount;
        final ReentrantLock[] keyLocks;

        StandaloneSnapshotView(StandaloneNamespace namespace, StandaloneUndoLayer undoLayer,
                               int entryCount, ReentrantLock[] keyLocks) {
            this.namespace = namespace;
            this.undoLayer = undoLayer;
            this.entryCount = entryCount;
            this.keyLocks = keyLocks;
        }

        @Override
        public Object get(Object key) {
            if (!(key instanceof String)) {
                return null;
            }
            return resolveSnapshotValue((String) key);
        }

        private Object resolveSnapshotValue(String key) {
            int stripe = keyLockIndex(key, keyLocks.length);
            if (undoLayer.frozen) {
                return resolveFrozenSnapshotValue(key, stripe);
            }

            if (undoLayer.mutated == 0) {
                Object value = undoLayer.baseValues.get(key);
                // Writers publish mutated before changing the base map. If this remains zero,
                // the base value observed above is the snapshot value and no stripe lock is needed.
                if (undoLayer.mutated == 0) {
                    return value == STANDALONE_REMOVED ? null : value;
                }
            }

            AtomicIntegerArray dirtyStripes = undoLayer.mutatedStripes;
            if (dirtyStripes != null && dirtyStripes.get(stripe) == 0) {
                Object value = undoLayer.baseValues.get(key);
                // The second acquire pairs with the writer's dirty-stripe publication. If a
                // concurrent mutation supplied the observed map value, this check sees the dirty bit.
                if (dirtyStripes.get(stripe) == 0) {
                    return value == STANDALONE_REMOVED ? null : value;
                }
            }

            ReentrantLock keyLock = keyLocks[stripe];
            keyLock.lock();
            try {
                return resolveFrozenSnapshotValue(key, stripe);
            } finally {
                keyLock.unlock();
            }
        }

        private Object resolveFrozenSnapshotValue(String key, int stripe) {
            Map<String, Object> changes = undoLayer.previousByStripe[stripe];
            Object previous = changes == null ? null : changes.get(key);
            Object value = previous != null ? previous : undoLayer.baseValues.get(key);
            return value == STANDALONE_REMOVED ? null : value;
        }

        @Override
        public int size() {
            return entryCount;
        }

        @Override
        public void writeEntriesTo(StandaloneCodec.SnapshotEntryConsumer consumer) {
            String[] keys = undoLayer.baseValues.keySet().toArray(new String[0]);
            Arrays.sort(keys);
            int written = 0;
            for (String key : keys) {
                Object value = resolveSnapshotValue(key);
                if (value != null && value != STANDALONE_REMOVED) {
                    consumer.accept(key, value);
                    written++;
                }
            }
            if (written != entryCount) {
                throw new CacheException("Standalone snapshot changed while it was being encoded");
            }
        }

        @Override
        public Set<Map.Entry<String, Object>> entrySet() {
            return new AbstractSet<>() {
                @Override
                public int size() {
                    return entryCount;
                }

                @Override
                public Iterator<Map.Entry<String, Object>> iterator() {
                    List<String> keys = new ArrayList<>();
                    writeEntriesTo((key, value) -> keys.add(key));
                    Iterator<String> iterator = keys.iterator();
                    return new Iterator<>() {
                        @Override
                        public boolean hasNext() {
                            return iterator.hasNext();
                        }

                        @Override
                        public Map.Entry<String, Object> next() {
                            String key = iterator.next();
                            return new SimpleImmutableEntry<>(key, get(key));
                        }
                    };
                }
            };
        }
    }

    private final Object stateLock;
    private final ReentrantLock[] keyMutationLocks;
    private final long maxMemoryBytes;
    private final long maxDiskBytes;
    private final boolean diskPersistenceEnabled;
    private final StandaloneFile standaloneFile;
    private final DiskCoordinator diskCoordinator;
    private final Host host;

    /**
     * Concurrent namespace permits lock-free live reads; identity changes at clear or small-map snapshot freeze.
     */
    private volatile ConcurrentHashMap<String, Object> values = new ConcurrentHashMap<>();
    private volatile StandaloneNamespace namespace = new StandaloneNamespace(values, 0);
    /**
     * Current map has an accepted full-snapshot write that has not started serialization yet.
     */
    private boolean snapshotPending;
    private StandaloneSnapshotHolder pendingSnapshotHolder;
    /**
     * Encoded top-level value offsets for the current standalone snapshot.
     */
    private volatile Map<String, StandaloneCodec.EncodedValueRange> valueRanges = Collections.emptyMap();
    /**
     * Removed standalone keys remain reserved until the corresponding file snapshot is durable.
     */
    private final ConcurrentHashMap<String, Long> pendingTransitions = new ConcurrentHashMap<>();
    private volatile boolean hasEntries;
    private long snapshotVersion;
    /**
     * Highest standalone snapshot version known to have completed successfully on disk.
     */
    private long persistedSnapshotVersion;
    /**
     * Serialized bytes reserved by the always-resident standalone namespace.
     */
    private long memoryBytes;
    /**
     * Exact standalone key count; guarded by {@link #stateLock}.
     */
    private int entryCount;

    /**
     * Shared release callback; avoids allocating a capturing lambda for every accepted snapshot.
     */
    private final Consumer<Map<String, Object>> snapshotReleaser = this::releaseSnapshot;

    public StandaloneTier(Object stateLock,
                          ReentrantLock[] keyMutationLocks,
                          long maxMemoryBytes,
                          long maxDiskBytes,
                          boolean diskPersistenceEnabled,
                          StandaloneFile standaloneFile,
                          DiskCoordinator diskCoordinator,
                          Host host) {
        this.stateLock = stateLock;
        this.keyMutationLocks = keyMutationLocks;
        this.maxMemoryBytes = maxMemoryBytes;
        this.maxDiskBytes = maxDiskBytes;
        this.diskPersistenceEnabled = diskPersistenceEnabled;
        this.standaloneFile = standaloneFile;
        this.diskCoordinator = diskCoordinator;
        this.host = host;
    }

    /**
     * Restores persisted standalone state from disk and returns the serialized byte budget reserved
     * by the standalone namespace.
     */
    public long restoreFromDisk() throws IOException {
        StandaloneFile.Snapshot restoredSnapshot = standaloneFile.readSnapshot();
        Map<String, Object> restoredValues = restoredSnapshot.values();
        int storedPayloadLength = restoredSnapshot.payloadLength();
        if (storedPayloadLength > maxMemoryBytes) {
            throw new IOException("standalone.clor exceeds the configured memory capacity");
        }
        long reservedBytes = restoredValues.isEmpty() ? 0L : storedPayloadLength;
        if (StandaloneFile.completeFileSize(storedPayloadLength) > maxDiskBytes) {
            throw new IOException("standalone.clor exceeds the configured disk capacity");
        }
        this.memoryBytes = reservedBytes;
        this.values = new ConcurrentHashMap<>(restoredValues);
        this.entryCount = restoredValues.size();
        this.namespace = new StandaloneNamespace(this.values, this.entryCount);
        this.valueRanges = restoredSnapshot.valueRanges();
        refreshPresenceLocked();
        return reservedBytes;
    }

    public boolean hasCurrentKey(String key) {
        return hasEntries && containsCurrentKey(key);
    }

    public boolean hasKeyOrTransition(String key) {
        if (!hasEntries) return false;
        return containsCurrentKey(key) || pendingTransitions.containsKey(key);
    }

    public boolean hasActiveDataOrTransitions() {
        return !values.isEmpty() || !pendingTransitions.isEmpty();
    }

    /**
     * Must be called while holding the key's mutation stripe.
     */
    public void rejectKeyConflict(String key) {
        if (hasKeyOrTransition(key)) {
            throw new CacheException("Cache key already contains standalone data or has a pending removal; wait for flushAsync() before reusing this key as a POJO");
        }
    }

    /**
     * Stores a supported scalar or user map in the global standalone namespace. Queue acceptance
     * precedes publication. The ordered disk worker patches an existing value in place when
     * the durable snapshot and encoded namespace size are unchanged; otherwise it replaces the
     * complete snapshot atomically.
     */
    public void put(String key, int keyUtf8Length, Object value) {
        final Object copiedValue;
        final int newValueSize;
        if (StandaloneCodec.isImmutableStandaloneValue(value)) {
            // Immutable scalars need neither a defensive copy nor a result wrapper; measuring
            // their encoded size once is cheaper than entering the recursive copy path.
            copiedValue = value;
            newValueSize = StandaloneCodec.measureStandaloneValueSize(value);
        } else {
            StandaloneCodec.CopiedValue copiedAndMeasured = StandaloneCodec.copyAndMeasureValue(value);
            copiedValue = copiedAndMeasured.value();
            newValueSize = copiedAndMeasured.encodedSize();
        }

        // Optimistically size the value this write replaces before taking the monitor. The
        // common payloads (String, String[]) cannot change identity or content in place, so a
        // confirmed identity match inside the monitor reuses this measurement.
        Object observedPrevious = currentValue(key);
        int observedPreviousSize = measureCheapValue(observedPrevious);

        boolean pojoProbeComplete = false;
        boolean pojoFileExists = false;
        byte[] encodedPatch = null;
        long encodedPatchSnapshotVersion = -1L;
        for (; ; ) {
            boolean probePojoFile = false;
            boolean encodePatch = false;
            long patchSnapshotVersion = -1L;
            synchronized (stateLock) {
                ReentrantLock keyLock = diskPersistenceEnabled ? keyMutationLock(key) : null;
                if (keyLock != null) {
                    keyLock.lock();
                }
                try {
                    host.ensureOpen();
                    host.ensureHomogeneousValueType(value.getClass());
                    // ConcurrentHashMap rejects null values, so one lookup distinguishes an update
                    // from an insertion without a separate containsKey call.
                    Object previousValue = currentValue(key);
                    boolean updatingExistingKey = previousValue != null;
                    boolean checkPojoDisk = diskPersistenceEnabled && !updatingExistingKey
                            && host.mayHaveUntrackedPojoFiles();
                    if (checkPojoDisk && !pojoProbeComplete) {
                        // Disk probing is deliberately outside the cache monitor. This path is only
                        // needed when startup or an unsuccessful clear may have left POJO files.
                        probePojoFile = true;
                    } else {
                        if (!updatingExistingKey) {
                            host.rejectPojoKeyConflict(key);
                            if (pojoFileExists && checkPojoDisk) {
                                throw new CacheException("Cache key already contains a POJO; remove it before storing standalone data");
                            }
                            if (entryCount >= StandaloneCodec.MAX_ENTRIES) {
                                throw new CacheException("A map may contain at most " + StandaloneCodec.MAX_ENTRIES + " entries");
                            }
                        }

                        StandaloneCodec.EncodedValueRange previousRange = updatingExistingKey
                                ? valueRanges.get(key) : null;
                        long nextSize;
                        if (updatingExistingKey) {
                            int previousValueSize;
                            if (previousRange != null) {
                                previousValueSize = previousRange.length;
                            } else if (previousValue == observedPrevious && observedPreviousSize >= 0) {
                                previousValueSize = observedPreviousSize;
                            } else {
                                previousValueSize = StandaloneCodec.measureStandaloneValueSize(previousValue);
                            }
                            nextSize = memoryBytes - previousValueSize + newValueSize;
                        } else {
                            nextSize = (entryCount == 0 ? 4L : memoryBytes)
                                    + 4L + keyUtf8Length + newValueSize;
                        }
                        if (nextSize < 0L || nextSize > PayloadCodec.MAX_PAYLOAD_SIZE) {
                            throw new CacheException("Standalone data exceeds the maximum payload size");
                        }
                        int payloadLength = (int) nextSize;
                        if (payloadLength > maxMemoryBytes) {
                            throw new CacheException("Standalone data exceeds memory cache capacity");
                        }
                        if (diskPersistenceEnabled
                                && StandaloneFile.completeFileSize(payloadLength) > maxDiskBytes) {
                            throw new CacheException("Standalone data exceeds disk cache capacity");
                        }

                        byte[] encodedReplacementValue = null;
                        StandaloneCodec.EncodedValueRange inPlaceRange = null;
                        if (diskPersistenceEnabled && updatingExistingKey
                                && namespace.activeSnapshots.isEmpty()
                                && snapshotVersion == persistedSnapshotVersion
                                && memoryBytes >= IN_PLACE_PATCH_MIN_PAYLOAD_BYTES
                                && previousRange != null && newValueSize == previousRange.length
                                && newValueSize <= memoryBytes / IN_PLACE_PATCH_MAX_VALUE_DIVISOR) {
                            if (encodedPatch == null
                                    || encodedPatchSnapshotVersion != snapshotVersion) {
                                // Encoding is the other uncommon reason to release the monitor:
                                // large durable snapshots can use a same-length in-place patch.
                                encodePatch = true;
                                patchSnapshotVersion = snapshotVersion;
                            } else {
                                encodedReplacementValue = encodedPatch;
                                inPlaceRange = previousRange;
                            }
                        }

                        if (!encodePatch) {
                            long acceptedSnapshotVersion = snapshotVersion + 1L;
                            if (diskPersistenceEnabled) {
                                Consumer<Map<String, StandaloneCodec.EncodedValueRange>> onPersisted = ranges ->
                                        snapshotPersisted(acceptedSnapshotVersion, ranges);
                                if (inPlaceRange != null) {
                                    diskCoordinator.enqueueStandalonePatch(standaloneFile, encodedReplacementValue,
                                            payloadLength, inPlaceRange.offset, onPersisted);
                                } else {
                                    // The worker pins this exact namespace only when serialization starts.
                                    // Queued snapshots superseded or folded before then need no map copy.
                                    enqueueSnapshotLocked(payloadLength, acceptedSnapshotVersion);
                                }
                            }

                            // Memory-only, in-place-patch, and superseded full-snapshot paths mutate
                            // in O(1); the count changes only for a newly inserted key.
                            if (diskPersistenceEnabled && !namespace.activeSnapshots.isEmpty()) {
                                putValueLocked(key, copiedValue, previousValue);
                            } else {
                                values.put(key, copiedValue);
                            }
                            if (!updatingExistingKey) {
                                entryCount++;
                            }
                            namespace.entryCount = entryCount;
                            snapshotVersion = acceptedSnapshotVersion;
                            if (payloadLength != memoryBytes) {
                                memoryBytes = payloadLength;
                                host.updateMemoryCapacityLocked(maxMemoryBytes - memoryBytes);
                            }
                            refreshPresenceLocked();
                            return;
                        }
                    }
                } finally {
                    if (keyLock != null) {
                        keyLock.unlock();
                    }
                }
            }

            if (probePojoFile) {
                pojoFileExists = host.pojoFileExists(key);
                pojoProbeComplete = true;
                continue;
            }
            if (encodePatch) {
                encodedPatch = StandaloneCodec.encodeValueBytes(copiedValue, newValueSize);
                encodedPatchSnapshotVersion = patchSnapshotVersion;
            }
        }
    }

    @SuppressWarnings("unchecked")
    public <T> T get(String key, Class<T> type) {
        // Both public lookup entry points check the cache lifecycle before reaching this
        // method. Keep the lock-protected check in getSlow for the miss path.
        Object value = currentValue(key);
        if (value != null) {
            Class<?> expectedType = StandaloneCodec.boxed(type);
            if (type != Object.class && !expectedType.isInstance(value)) {
                throw new CacheException("Cache key is associated with standalone type "
                        + value.getClass().getName() + ", not " + type.getName());
            }
            return (T) StandaloneCodec.copyStoredValue(value);
        }
        return getSlow(key, type);
    }

    /**
     * Resolves in-memory namespace state under the lock and checks the POJO disk path outside it.
     */
    @SuppressWarnings("unchecked")
    private <T> T getSlow(String key, Class<T> type) {
        Utf8Codec.validateCacheKey(key);
        final boolean checkPojoDisk;
        synchronized (stateLock) {
            ReentrantLock keyLock = diskPersistenceEnabled ? keyMutationLock(key) : null;
            if (keyLock != null) {
                keyLock.lock();
            }
            try {
                host.ensureOpen();
                // Recheck the current namespace while coordinated with a disk-only POJO put.
                Object value = currentValue(key);
                if (value != null) {
                    Class<?> expectedType = StandaloneCodec.boxed(type);
                    if (type != Object.class && !expectedType.isInstance(value)) {
                        throw new CacheException("Cache key is associated with standalone type "
                                + value.getClass().getName() + ", not " + type.getName());
                    }
                    return (T) StandaloneCodec.copyStoredValue(value);
                }
                if (pendingTransitions.containsKey(key)) {
                    return null;
                }
                if (host.hasPojoForStandaloneLookup(key)) {
                    throw new CacheException("Cache key is associated with a POJO, not standalone type "
                            + type.getName());
                }
                checkPojoDisk = diskPersistenceEnabled && host.mayHaveUntrackedPojoFiles();
            } finally {
                if (keyLock != null) {
                    keyLock.unlock();
                }
            }
        }

        // Reopened caches and unconfirmed clears may still have untracked POJO files. Fresh
        // sessions and successfully cleared caches have all live POJOs represented by keyStates.
        if (checkPojoDisk && host.pojoFileExists(key)) {
            throw new CacheException("Cache key is associated with a POJO, not standalone type "
                    + type.getName());
        }
        return null;
    }

    /**
     * Removes a standalone entry if present, coordinating with disk-only POJO mutations for the
     * same key.
     */
    public boolean removeIfPresent(String key) {
        if (!hasEntries || !containsCurrentKey(key)) {
            return false;
        }
        return remove(key);
    }

    /**
     * Removes a standalone entry while coordinating with disk-only POJO mutations for the same key.
     */
    private boolean remove(String key) {
        // Key validation and the cheap previous-value measurement happen before the monitor;
        // both results are reused inside the lock when the entry is unchanged.
        int keyLength = Utf8Codec.validateCacheKeyAndGetLength(key);
        Object observedValue = currentValue(key);
        int observedValueSize = measureCheapValue(observedValue);
        // measureStandaloneEntrySize is the 4-byte key length prefix, key bytes, and value.
        int observedEntrySize = observedValueSize < 0 ? -1 : 4 + keyLength + observedValueSize;
        synchronized (stateLock) {
            ReentrantLock keyLock = diskPersistenceEnabled ? keyMutationLock(key) : null;
            if (keyLock != null) {
                keyLock.lock();
            }
            try {
                host.ensureOpen();
                Object previousValue = currentValue(key);
                if (previousValue == null) {
                    return false;
                }

                boolean becomesEmpty = entryCount == 1;
                int previousEntrySize = previousValue == observedValue && observedEntrySize >= 0
                        ? observedEntrySize
                        : StandaloneCodec.measureStandaloneEntrySize(key, previousValue);
                long nextSize = becomesEmpty ? 0L : memoryBytes - previousEntrySize;
                if (!becomesEmpty && (nextSize < 4L || nextSize > PayloadCodec.MAX_PAYLOAD_SIZE)) {
                    throw new CacheException("Standalone size accounting became invalid");
                }
                int replacementPayloadLength = (int) nextSize;
                if (replacementPayloadLength > maxMemoryBytes) {
                    throw new CacheException("Standalone data exceeds memory cache capacity");
                }
                if (diskPersistenceEnabled && replacementPayloadLength != 0
                        && StandaloneFile.completeFileSize(replacementPayloadLength) > maxDiskBytes) {
                    throw new CacheException("Standalone data exceeds disk cache capacity");
                }

                long acceptedSnapshotVersion = snapshotVersion + 1L;
                if (diskPersistenceEnabled) {
                    Consumer<Map<String, StandaloneCodec.EncodedValueRange>> onSuccess = ranges ->
                            snapshotPersisted(acceptedSnapshotVersion, ranges);
                    if (becomesEmpty) {
                        diskCoordinator.enqueueStandaloneClear(standaloneFile, onSuccess);
                        snapshotPending = false;
                        pendingSnapshotHolder = null;
                    } else {
                        enqueueSnapshotLocked(replacementPayloadLength, acceptedSnapshotVersion);
                    }
                    valueRanges = Collections.emptyMap();
                    pendingTransitions.put(key, acceptedSnapshotVersion);
                }
                if (becomesEmpty && diskPersistenceEnabled) {
                    // The queued clear supersedes the namespace on disk. Retain the old generation
                    // intact for any serializer already holding a snapshot view, then start empty.
                    replaceNamespaceLocked();
                } else if (diskPersistenceEnabled && !namespace.activeSnapshots.isEmpty()) {
                    removeValueLocked(key, previousValue);
                } else {
                    values.remove(key);
                }
                entryCount--;
                namespace.entryCount = entryCount;
                snapshotVersion = acceptedSnapshotVersion;
                if (replacementPayloadLength != memoryBytes) {
                    memoryBytes = replacementPayloadLength;
                    host.updateMemoryCapacityLocked(maxMemoryBytes - memoryBytes);
                }
                refreshPresenceLocked();
                return true;
            } finally {
                if (keyLock != null) {
                    keyLock.unlock();
                }
            }
        }
    }

    /**
     * Must be called while holding {@code stateLock} for memory-only caches.
     */
    public void clearMemoryOnlyLocked() {
        replaceNamespaceLocked();
        entryCount = 0;
        snapshotPending = false;
        pendingSnapshotHolder = null;
        valueRanges = Collections.emptyMap();
        snapshotVersion++;
        memoryBytes = 0L;
        refreshPresenceLocked();
    }

    /**
     * Returns the snapshot version to assign to an upcoming disk clear barrier.
     * Must be called while holding {@code stateLock}.
     */
    public long nextSnapshotVersionLocked() {
        return snapshotVersion + 1L;
    }

    /**
     * Must be called while holding {@code stateLock} after the clear barrier succeeds.
     */
    public void onDiskClearSucceededLocked(long acceptedSnapshotVersion) {
        if (acceptedSnapshotVersion > persistedSnapshotVersion) {
            persistedSnapshotVersion = acceptedSnapshotVersion;
        }
        clearTransitionsThroughLocked(acceptedSnapshotVersion);
    }

    /**
     * Publishes the cleared namespace state after queue acceptance of the clear barrier.
     * Must be called while holding {@code stateLock}.
     */
    public void finishDiskClearLocked(long acceptedSnapshotVersion) {
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            if (entry.getValue() != STANDALONE_REMOVED) {
                pendingTransitions.put(entry.getKey(), acceptedSnapshotVersion);
            }
        }
        snapshotVersion = acceptedSnapshotVersion;
        replaceNamespaceLocked();
        entryCount = 0;
        snapshotPending = false;
        pendingSnapshotHolder = null;
        valueRanges = Collections.emptyMap();
        memoryBytes = 0L;
        refreshPresenceLocked();
    }

    private ReentrantLock keyMutationLock(String key) {
        return keyMutationLocks[keyLockIndex(key, keyMutationLocks.length)];
    }

    private static int keyLockIndex(String key, int stripeCount) {
        int hash = key.hashCode();
        hash ^= hash >>> 16;
        return hash & (stripeCount - 1);
    }

    /**
     * Returns the encoded size of a previous standalone value when it can be measured cheaply
     * without the cache monitor, or -1 when the value needs the general recursive measurement.
     */
    private static int measureCheapValue(Object value) {
        if (value instanceof String || value instanceof String[]) {
            try {
                return StandaloneCodec.measureStandaloneValueSize(value);
            } catch (RuntimeException invalid) {
                // A validated stored value cannot normally fail; fall back to the in-lock path.
                return -1;
            }
        }
        return -1;
    }

    /**
     * Queues a full namespace snapshot for the accepted version. Must be called while holding
     * {@code stateLock}. While the previous snapshot task is still queued, its unpinned holder is
     * reused and only its version advances; the coordinator then folds the mutation into that
     * task in place, so coalescing allocates neither a task, a holder, nor callbacks.
     */
    private void enqueueSnapshotLocked(int payloadLength, long acceptedSnapshotVersion) {
        StandaloneSnapshotHolder snapshotHolder = pendingSnapshotHolder;
        if (snapshotHolder == null || snapshotHolder.namespace != namespace
                || snapshotHolder.snapshotView != null) {
            snapshotHolder = new StandaloneSnapshotHolder(namespace, acceptedSnapshotVersion);
        }
        diskCoordinator.enqueueStandaloneWrite(standaloneFile, stateLock, snapshotHolder,
                snapshotReleaser, payloadLength, snapshotHolder);
        // Advance the version only after queue acceptance: a rejected mutation must not change
        // the snapshot an already accepted task will persist.
        snapshotHolder.version = acceptedSnapshotVersion;
        pendingSnapshotHolder = snapshotHolder;
        valueRanges = Collections.emptyMap();
        snapshotPending = true;
    }

    /**
     * Freezes the exact flush boundary immediately when a standalone snapshot is pending.
     * Must be called while holding {@code stateLock}.
     */
    public void pinPendingSnapshotLocked() {
        if (snapshotPending && pendingSnapshotHolder != null) {
            pinSnapshotLocked(pendingSnapshotHolder);
        }
    }

    /**
     * Must be called while holding {@code stateLock}.
     */
    private Map<String, Object> pinSnapshotLocked(StandaloneSnapshotHolder holder) {
        if (!Thread.holdsLock(stateLock)) {
            throw new IllegalStateException("Standalone snapshot must be pinned under the cache lock");
        }
        if (holder.snapshotView != null) {
            return holder.snapshotView;
        }
        StandaloneUndoLayer layer = new StandaloneUndoLayer(holder.version, holder.namespace.values,
                holder.namespace.values.size() <= STANDALONE_SNAPSHOT_COPY_THRESHOLD,
                keyMutationLocks.length);
        // A detached generation cannot be mutated again, so its base and undo records are stable.
        if (holder.namespace == namespace) {
            holder.namespace.activeSnapshots.add(layer);
            holder.namespace.liveBaseSnapshots.add(layer);
        } else {
            layer.frozen = true;
        }
        holder.snapshotView = new StandaloneSnapshotView(holder.namespace, layer,
                holder.namespace.entryCount, keyMutationLocks);
        return holder.snapshotView;
    }

    private void releaseSnapshot(Map<String, Object> snapshot) {
        if (!(snapshot instanceof StandaloneSnapshotView view)) {
            return;
        }
        List<String> tombstonesToRemove = Collections.emptyList();
        synchronized (stateLock) {
            StandaloneNamespace targetNamespace = view.namespace;
            if (targetNamespace == namespace) {
                targetNamespace.activeSnapshots.remove(view.undoLayer);
                targetNamespace.liveBaseSnapshots.remove(view.undoLayer);
                if (targetNamespace.activeSnapshots.isEmpty() && !targetNamespace.tombstones.isEmpty()) {
                    tombstonesToRemove = new ArrayList<>(targetNamespace.tombstones);
                    targetNamespace.tombstones.clear();
                }
                if (snapshotVersion == view.undoLayer.version) {
                    snapshotPending = false;
                    pendingSnapshotHolder = null;
                }
            }
        }
        // Conditional removal is safe if a new snapshot or reinsertion races cleanup: a live
        // replacement no longer equals the tombstone sentinel and is therefore retained.
        for (String key : tombstonesToRemove) {
            view.namespace.values.remove(key, STANDALONE_REMOVED);
        }
    }

    /**
     * Must be called while holding {@code stateLock}. For small namespaces, freeze the current map
     * once and let all snapshots sharing it read the frozen base. Large namespaces use sparse
     * undo records so a mutation does not clone the complete namespace.
     */
    private boolean freezeSmallSnapshotBaseLocked(StandaloneNamespace targetNamespace) {
        ConcurrentHashMap<String, Object> currentValues = targetNamespace.values;
        boolean copyRequired = false;
        for (StandaloneUndoLayer layer : targetNamespace.liveBaseSnapshots) {
            if (layer.copyOnWriteEligible) {
                copyRequired = true;
                break;
            }
        }
        if (!copyRequired) {
            return false;
        }
        ConcurrentHashMap<String, Object> copiedValues = new ConcurrentHashMap<>(currentValues);
        targetNamespace.values = copiedValues;
        values = copiedValues;
        // Every layer in this list shared currentValues. Publish frozen only after the copy is
        // complete and the live namespace points at its replacement map.
        for (StandaloneUndoLayer layer : targetNamespace.liveBaseSnapshots) {
            layer.frozen = true;
        }
        targetNamespace.liveBaseSnapshots.clear();
        return true;
    }

    /**
     * Must be called while holding {@code stateLock}; publishes a value with sparse undo records when needed.
     */
    private void putValueLocked(String key, Object value, Object previousValue) {
        StandaloneNamespace currentNamespace = namespace;
        if (currentNamespace.liveBaseSnapshots.isEmpty()
                || freezeSmallSnapshotBaseLocked(currentNamespace)) {
            currentNamespace.values.put(key, value);
            return;
        }
        Object undoValue = previousValue != null ? previousValue : STANDALONE_REMOVED;
        int stripe = keyLockIndex(key, keyMutationLocks.length);
        for (StandaloneUndoLayer layer : currentNamespace.liveBaseSnapshots) {
            markSnapshotStripeMutated(layer, stripe);
            Map<String, Object> changes = layer.previousByStripe[stripe];
            if (changes == null) {
                changes = new HashMap<>();
                layer.previousByStripe[stripe] = changes;
            }
            changes.putIfAbsent(key, undoValue);
        }
        currentNamespace.values.put(key, value);
    }

    /**
     * Must be called while holding {@code stateLock}; preserves removed keys while a live snapshot needs them.
     */
    private void removeValueLocked(String key, Object previousValue) {
        StandaloneNamespace currentNamespace = namespace;
        if (currentNamespace.liveBaseSnapshots.isEmpty()
                || freezeSmallSnapshotBaseLocked(currentNamespace)) {
            currentNamespace.values.remove(key);
            return;
        }
        int stripe = keyLockIndex(key, keyMutationLocks.length);
        Object undoValue = previousValue != null ? previousValue : STANDALONE_REMOVED;
        boolean needsTombstone = false;
        for (StandaloneUndoLayer layer : currentNamespace.liveBaseSnapshots) {
            needsTombstone = true;
            markSnapshotStripeMutated(layer, stripe);
            Map<String, Object> changes = layer.previousByStripe[stripe];
            if (changes == null) {
                changes = new HashMap<>();
                layer.previousByStripe[stripe] = changes;
            }
            changes.putIfAbsent(key, undoValue);
        }
        if (needsTombstone) {
            currentNamespace.values.put(key, STANDALONE_REMOVED);
            currentNamespace.tombstones.add(key);
        } else {
            currentNamespace.values.remove(key);
        }
    }

    /**
     * Must be called while holding {@code stateLock} and the key's mutation stripe.
     */
    private void markSnapshotStripeMutated(StandaloneUndoLayer layer, int stripe) {
        AtomicIntegerArray dirtyStripes = layer.mutatedStripes;
        if (dirtyStripes == null) {
            dirtyStripes = new AtomicIntegerArray(keyMutationLocks.length);
            layer.mutatedStripes = dirtyStripes;
        }
        // Publish the dirty stripe before either the undo map or base map is modified. The
        // volatile global flag follows the array publication and is rechecked by the zero-mutation fast path.
        dirtyStripes.set(stripe, 1);
        layer.mutated = 1;
    }

    private Object currentValue(String key) {
        Object value = values.get(key);
        return value == STANDALONE_REMOVED ? null : value;
    }

    private boolean containsCurrentKey(String key) {
        return currentValue(key) != null;
    }

    private void replaceNamespaceLocked() {
        StandaloneNamespace previousNamespace = namespace;
        // The old generation is no longer writable after this monitor-protected transition.
        // Existing snapshot views can therefore resolve their undo records without stripe locks.
        for (StandaloneUndoLayer layer : previousNamespace.activeSnapshots) {
            layer.frozen = true;
        }
        ConcurrentHashMap<String, Object> newValues = new ConcurrentHashMap<>();
        values = newValues;
        namespace = new StandaloneNamespace(newValues, 0);
    }

    private void refreshPresenceLocked() {
        hasEntries = entryCount != 0 || !pendingTransitions.isEmpty();
    }

    /**
     * Completion callback from the ordered disk worker.
     */
    private void snapshotPersisted(
            long completedVersion, Map<String, StandaloneCodec.EncodedValueRange> ranges) {
        synchronized (stateLock) {
            if (completedVersion > persistedSnapshotVersion) {
                persistedSnapshotVersion = completedVersion;
            }
            if (ranges != null && snapshotVersion == completedVersion) {
                valueRanges = ranges;
            }
            clearTransitionsThroughLocked(completedVersion);
        }
    }

    /**
     * Must be called while holding {@code stateLock}.
     */
    private void clearTransitionsThroughLocked(long completedVersion) {
        Iterator<Map.Entry<String, Long>> iterator = pendingTransitions.entrySet().iterator();
        boolean changed = false;
        while (iterator.hasNext()) {
            if (iterator.next().getValue() <= completedVersion) {
                iterator.remove();
                changed = true;
            }
        }
        if (changed) {
            refreshPresenceLocked();
        }
    }
}

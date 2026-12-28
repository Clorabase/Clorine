package com.clorabase.clorine;

import com.clorabase.clorine.codecs.ModelFactory;
import com.clorabase.clorine.codecs.PayloadCodec;
import com.clorabase.clorine.codecs.StandaloneCodec;
import com.clorabase.clorine.codecs.Utf8Codec;
import com.clorabase.clorine.internals.DiskCoordinator;
import com.clorabase.clorine.internals.EntryFileIO;
import com.clorabase.clorine.internals.FileStore;
import com.clorabase.clorine.internals.MemoryTier;
import com.clorabase.clorine.internals.StandaloneFile;
import com.clorabase.clorine.internals.StandaloneTier;

import java.io.File;
import java.io.IOException;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;

/**
 * Coordinates cache-visible state; L1 hits bypass the state monitor through MemoryTier.
 */
final class ClorineCache implements Cache {
    /**
     * Distinguishes a lock-free lookup miss from a result that must fall back to the state lock.
     */
    private static final Object DISK_LOOKUP_FALLBACK = new Object();

    private static final int KEY_MUTATION_LOCK_STRIPES = 64;
    private final Object lock = new Object();
    /**
     * Excludes lock-bypassing disk/key-state transitions while clear and close establish cache-wide ordering boundaries.
     */
    private final ReentrantReadWriteLock lifecycleLock = new ReentrantReadWriteLock();
    /**
     * Serializes cache-visible transitions for the same key without coupling unrelated keys.
     */
    private final ReentrantLock[] keyMutationLocks = createKeyMutationLocks();
    private final long maxMemoryBytes;
    private final long maxDiskBytes;
    private final boolean diskPersistenceEnabled;
    private final FileStore fileStore;
    private final DiskCoordinator diskCoordinator;
    private final StandaloneFile standaloneFile;

    private final MemoryTier memory;
    private final StandaloneTier standalone;
    /**
     * Called under {@link #lock} when a disk-backed L1 entry is evicted.
     */
    private final Consumer<String> memoryEvictionCleanup = this::cleanupEvictedMemoryKeyLocked;
    /**
     * State is published through a concurrent map; each key's transitions use its mutation stripe.
     */
    private final ConcurrentHashMap<String, KeyState> keyStates = new ConcurrentHashMap<>();
    /**
     * Reverse lookup for resolved entry paths; concurrent because disk-only writers bypass {@link #lock}.
     */
    private final ConcurrentHashMap<File, String> keyByFile = new ConcurrentHashMap<>();
    /**
     * Keys whose live state still needs deterministic entry-path resolution.
     */
    private final Set<String> unresolvedEntryFileKeys = ConcurrentHashMap.newKeySet();
    private volatile long clearVersion;
    /**
     * True when startup found surviving POJO files not yet fully invalidated by a successful clear.
     */
    private volatile boolean hasPreexistingDiskEntries;
    /**
     * Accepted clears not yet covered by a later successful clear; mutated under {@link #lock}.
     */
    private volatile long pendingOrFailedClears;
    private volatile boolean closed;
    /**
     * Immutable after first publication; enables unchecked hits through a homogeneous TypedCache.
     */
    private volatile Class<?> homogeneousType;

    private static ReentrantLock[] createKeyMutationLocks() {
        ReentrantLock[] locks = new ReentrantLock[KEY_MUTATION_LOCK_STRIPES];
        for (int i = 0; i < locks.length; i++) {
            locks[i] = new ReentrantLock();
        }
        return locks;
    }

    private ReentrantLock keyMutationLock(String key) {
        int hash = key.hashCode();
        hash ^= hash >>> 16;
        return keyMutationLocks[hash & (keyMutationLocks.length - 1)];
    }

    ClorineCache(File directory, CacheConfig config) {
        this(directory, config, true);
    }

    /**
     * Creates an instance with persistence disabled and no disk resources.
     */
    ClorineCache(CacheConfig config) {
        this(null, config, false);
    }

    private ClorineCache(File directory, CacheConfig config, boolean diskPersistenceEnabled) {
        if (config == null) {
            throw new CacheException("CacheConfig must not be null");
        }
        if (diskPersistenceEnabled && directory == null) {
            throw new CacheException("Cache directory must not be null");
        }
        this.maxMemoryBytes = config.maxMemoryBytes();
        this.memory = new MemoryTier(maxMemoryBytes);
        this.diskPersistenceEnabled = diskPersistenceEnabled;
        this.maxDiskBytes = diskPersistenceEnabled ? config.maxDiskBytes() : 0L;

        StandaloneTier.Host standaloneHost = createStandaloneHost();
        if (diskPersistenceEnabled) {
            FileStore.EvictionListener evictionListener = new FileStore.EvictionListener() {
                @Override
                public void onEvicted(File file, String embeddedKey) {
                    String evictedKey = embeddedKey != null ? embeddedKey : findKeyForEvictedFile(file);
                    if (evictedKey != null) {
                        markDiskEvicted(evictedKey);
                    }
                }

                @Override
                public boolean requiresEmbeddedKey() {
                    return false;
                }
            };
            try {
                this.fileStore = new FileStore(directory);
                this.standaloneFile = new StandaloneFile(directory, new File(directory, "temporary"));
                this.diskCoordinator = new DiskCoordinator(fileStore, maxDiskBytes, config.maxPendingOperations(), evictionListener);
                this.standalone = new StandaloneTier(lock, keyMutationLocks, maxMemoryBytes, maxDiskBytes,
                        true, standaloneFile, diskCoordinator, standaloneHost);
                long standaloneReservedBytes = this.standalone.restoreFromDisk();
                this.memory.setMaxBytes(maxMemoryBytes - standaloneReservedBytes);
                this.hasPreexistingDiskEntries = this.fileStore.initializeDiskUsageAndCheckEntries(
                        maxDiskBytes, this.standaloneFile.length());
            } catch (IOException e) {
                throw new CacheException("Unable to initialize Clorine cache directory", e);
            }
        } else {
            this.fileStore = null;
            this.diskCoordinator = null;
            this.standaloneFile = null;
            this.standalone = new StandaloneTier(lock, keyMutationLocks, maxMemoryBytes, 0L,
                    false, null, null, standaloneHost);
        }
    }

    private StandaloneTier.Host createStandaloneHost() {
        return new StandaloneTier.Host() {
            @Override
            public void ensureOpen() {
                ClorineCache.this.ensureOpen();
            }

            @Override
            public void ensureHomogeneousValueType(Class<?> valueClass) {
                ClorineCache.this.ensureHomogeneousValueType(valueClass);
            }

            @Override
            public void rejectPojoKeyConflict(String key) {
                ClorineCache.this.rejectPojoKeyConflict(key);
            }

            @Override
            public boolean hasPojoForStandaloneLookup(String key) {
                MemoryTier.Entry memoryEntry = memory.peek(key);
                KeyState state = keyStates.get(key);
                return memoryEntry != null && memoryEntry.isValid()
                        || state != null && state.modelClass != null;
            }

            @Override
            public boolean mayHaveUntrackedPojoFiles() {
                return hasPreexistingDiskEntries || pendingOrFailedClears > 0L;
            }

            @Override
            public boolean pojoFileExists(String key) {
                return fileStore.entryExists(fileStore.fileForKey(Utf8Codec.encodeCacheKey(key)));
            }

            @Override
            public void updateMemoryCapacityLocked(long capacityBytes) {
                ClorineCache.this.updateMemoryCapacityLocked(capacityBytes);
            }
        };
    }

    @Override
    public void put(String key, Object value) {
        if (value == null) {
            if (diskPersistenceEnabled) {
                Utf8Codec.encodeCacheKey(key);
            } else {
                Utf8Codec.validateCacheKey(key);
            }
            throw new CacheException("Cache value must not be null");
        }
        if (StandaloneCodec.isStandaloneValue(value)) {
            int keyUtf8Length = Utf8Codec.validateCacheKeyAndGetLength(key);
            ensureHomogeneousValueType(value.getClass());
            standalone.put(key, keyUtf8Length, value);
            return;
        }
        byte[] keyBytes;
        if (diskPersistenceEnabled) {
            keyBytes = Utf8Codec.encodeCacheKey(key);
        } else {
            Utf8Codec.validateCacheKey(key);
            keyBytes = null;
        }
        final Class<?> modelClass = value.getClass();
        ensureHomogeneousValueType(modelClass);
        ModelFactory.ModelMetadata modelMetadata = ModelFactory.metadata(modelClass);

        if (!diskPersistenceEnabled) {
            putMemoryOnlyPojo(key, value, modelClass, modelMetadata);
            return;
        }

        final PayloadCodec.EncodedPayload payload = encodePojoPayload(value, modelMetadata);
        boolean payloadTransferred = false;
        try {
            final int payloadLength = payload.length;
            if (payloadLength > PayloadCodec.MAX_PAYLOAD_SIZE) {
                throw new CacheException("Serialized payload exceeds the maximum size");
            }

            final boolean fitsDisk = FileStore.completeFileSize(keyBytes, payloadLength) <= maxDiskBytes;
            // Hash outside the cache lock. Skipped entirely when this key state already holds
            // its resolved entry file, which is the steady state for rewrites.
            KeyState existingBeforeLock = keyStates.get(key);
            File precomputedEntryFile = existingBeforeLock == null || existingBeforeLock.entryFile == null
                    ? fileStore.fileForKey(keyBytes) : null;

            // Only the disk-only POJO path bypasses the state monitor and therefore needs
            // lifecycle exclusion against clear()/close(). Check its eligibility first so
            // ordinary L1-fitting writes avoid the shared lifecycle RW-lock state entirely.
            boolean diskOnlyAccepted = false;
            if (payloadLength > memory.maxBytes() && memory.peek(key) == null) {
                diskOnlyAccepted = tryPutDiskOnlyPojo(key, keyBytes, modelClass, payload,
                        payloadLength, fitsDisk, precomputedEntryFile);
                payloadTransferred = diskOnlyAccepted;
            }
            if (!diskOnlyAccepted) {
                payloadTransferred = putDiskBackedPojoLocked(key, value, keyBytes, modelClass, payload,
                        payloadLength, fitsDisk, precomputedEntryFile);
            }
        } finally {
            if (!payloadTransferred) {
                payload.release();
            }
        }
    }

    private void putMemoryOnlyPojo(String key, Object value, Class<?> modelClass,
                                   ModelFactory.ModelMetadata modelMetadata) {
        final int payloadLength;
        try {
            payloadLength = PayloadCodec.measureEncodedSize(value, modelMetadata);
        } catch (CacheException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new CacheException("Model serialization failed", e);
        }
        if (payloadLength > maxMemoryBytes) {
            throw new CacheException("Entry exceeds memory cache capacity");
        }

        synchronized (lock) {
            ensureOpen();
            ensureHomogeneousValueType(modelClass);
            rejectStandaloneKeyConflict(key);
            if (payloadLength > memory.maxBytes()) {
                throw new CacheException("Entry exceeds available memory cache capacity");
            }
            putMemoryLocked(key, value, payloadLength);
        }
    }

    private static PayloadCodec.EncodedPayload encodePojoPayload(
            Object value, ModelFactory.ModelMetadata modelMetadata) {
        try {
            return PayloadCodec.encodeOwned(value, modelMetadata);
        } catch (CacheException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new CacheException("Model serialization failed", e);
        }
    }

    /**
     * Validates and resolves the key state for a disk-backed POJO write while holding the key's
     * mutation stripe. Cleans up unused newly allocated state if the model class conflicts.
     */
    private KeyState preparePojoWriteStateLocked(String key, Class<?> modelClass,
                                                 byte[] keyBytes, File precomputedEntryFile) {
        KeyState state = stateForKey(key);
        if (state.modelClass != null && state.modelClass != modelClass) {
            String associatedClassName = state.modelClass.getName();
            cleanupStateIfUnused(key, state);
            throw new CacheException("Cache key is already associated with model class " + associatedClassName);
        }
        if (state.entryFile == null) {
            setEntryFileLocked(key, state, precomputedEntryFile != null
                    ? precomputedEntryFile : fileStore.fileForKey(keyBytes));
        }
        return state;
    }

    private boolean tryPutDiskOnlyPojo(String key, byte[] keyBytes, Class<?> modelClass,
                                       PayloadCodec.EncodedPayload payload, int payloadLength,
                                       boolean fitsDisk, File precomputedEntryFile) {
        lifecycleLock.readLock().lock();
        try {
            ReentrantLock keyLock = keyMutationLock(key);
            keyLock.lock();
            try {
                ensureOpen();
                ensureHomogeneousValueType(modelClass);
                rejectStandaloneKeyConflict(key);
                // A same-key memory writer may have completed between the first peek and
                // this stripe acquisition. In that case fall back to the L1 writer path.
                if (payloadLength <= memory.maxBytes() || memory.peek(key) != null) {
                    return false;
                }
                if (!fitsDisk) {
                    throw new CacheException("Entry exceeds both memory and disk cache capacities");
                }
                KeyState state = preparePojoWriteStateLocked(key, modelClass, keyBytes, precomputedEntryFile);
                final long acceptedVersion = state.version + 1L;
                try {
                    diskCoordinator.enqueueWrite(key, state.diskState, state.entryFile, keyBytes, payload,
                            result -> completePojoWrite(key, state, acceptedVersion, result));
                } catch (CacheException e) {
                    // A rejected queue reservation must not leave a newly allocated
                    // but otherwise unused KeyState or reverse-path index behind.
                    cleanupStateIfUnused(key, state);
                    throw e;
                }
                state.modelClass = modelClass;
                state.lastReadRefreshMillis = 0L;
                state.diskVisible = false;
                state.diskWritePending = true;
                state.tombstone = false;
                // Publish the new version only after queue acceptance and all state fields.
                state.version = acceptedVersion;
                return true;
            } finally {
                keyLock.unlock();
            }
        } finally {
            lifecycleLock.readLock().unlock();
        }
    }

    private boolean putDiskBackedPojoLocked(String key, Object value, byte[] keyBytes,
                                            Class<?> modelClass, PayloadCodec.EncodedPayload payload,
                                            int payloadLength, boolean fitsDisk,
                                            File precomputedEntryFile) {
        boolean payloadTransferred = false;
        synchronized (lock) {
            ReentrantLock keyLock = keyMutationLock(key);
            keyLock.lock();
            try {
                ensureOpen();
                ensureHomogeneousValueType(modelClass);
                rejectStandaloneKeyConflict(key);
                final boolean fitsMemory = payloadLength <= memory.maxBytes();
                if (!fitsMemory && !fitsDisk) {
                    throw new CacheException("Entry exceeds both memory and disk cache capacities");
                }
                KeyState state = preparePojoWriteStateLocked(key, modelClass, keyBytes, precomputedEntryFile);
                // Queue acceptance happens before any visible state change. A full queue therefore
                // leaves the previous memory and disk value logically untouched.
                final long acceptedVersion = state.version + 1L;
                final File entryFile = state.entryFile;
                try {
                    if (fitsDisk) {
                        diskCoordinator.enqueueWrite(key, state.diskState, entryFile, keyBytes, payload,
                                result -> completePojoWrite(key, state, acceptedVersion, result));
                        payloadTransferred = true;
                    } else {
                        boolean previousDiskVisible = state.diskVisible;
                        boolean previousTombstone = state.tombstone;
                        state.tombstone = true;
                        state.diskVisible = false;
                        try {
                            enqueueDeleteMutationLocked("remove disk-only predecessor", key, state, entryFile, acceptedVersion);
                        } catch (CacheException e) {
                            state.diskVisible = previousDiskVisible;
                            state.tombstone = previousTombstone;
                            throw e;
                        }
                    }
                } catch (CacheException e) {
                    cleanupStateIfUnused(key, state);
                    throw e;
                }

                state.modelClass = modelClass;
                state.lastReadRefreshMillis = 0L;
                state.diskVisible = false;
                state.diskWritePending = fitsDisk;
                state.tombstone = !fitsDisk;
                if (!fitsDisk) {
                    state.diskSize = -1L;
                }
                state.version = acceptedVersion;
                if (fitsMemory) {
                    putMemoryLocked(key, value, payloadLength);
                } else {
                    removeMemoryLocked(key);
                }
                return payloadTransferred;
            } finally {
                keyLock.unlock();
            }
        }
    }

    private void completePojoWrite(String key, KeyState state, long acceptedVersion,
                                   DiskCoordinator.MutationResult result) {
        lifecycleLock.readLock().lock();
        ReentrantLock keyLock = keyMutationLock(key);
        keyLock.lock();
        try {
            diskCoordinator.clearPendingWriteIfCurrent(state.diskState, result.writeHandle());
            if (result.succeeded()) {
                if (keyStates.get(key) == state && state.version == acceptedVersion) {
                    state.diskVisible = true;
                    state.diskWritePending = false;
                    state.lastReadRefreshMillis = 0L;
                    state.diskSize = result.diskSize();
                    state.tombstone = false;
                    cleanupStateIfUnused(key, state);
                }
            } else if (result.failure() != null) {
                if (keyStates.get(key) == state && state.version == acceptedVersion) {
                    state.diskVisible = false;
                    state.diskWritePending = false;
                    state.lastReadRefreshMillis = 0L;
                    state.diskSize = result.diskSize();
                    state.tombstone = result.targetMayRemain();
                    cleanupStateIfUnused(key, state);
                }
            }
        } finally {
            keyLock.unlock();
            lifecycleLock.readLock().unlock();
        }
    }

    /**
     * Must be called while holding the key's mutation stripe.
     */
    private void rejectStandaloneKeyConflict(String key) {
        standalone.rejectKeyConflict(key);
    }

    /**
     * Must be called while holding the key's mutation stripe; disk probes stay outside locks.
     */
    private void rejectPojoKeyConflict(String key) {
        MemoryTier.Entry memoryEntry = memory.peek(key);
        if (memoryEntry != null && memoryEntry.isValid()) {
            throw new CacheException("Cache key already contains a POJO; remove it before storing standalone data");
        }
        KeyState state = keyStates.get(key);
        if (state != null && (state.modelClass != null || state.diskVisible
                || state.diskWritePending || state.tombstone)) {
            throw new CacheException("Cache key already contains or is replacing a POJO; remove it before storing standalone data");
        }
    }

    @Override
    public <T> TypedCache<T> typed(Class<T> type) {
        if (type == null) {
            throw new CacheException("Model type must not be null");
        }
        if (StandaloneCodec.isStandaloneType(type)) {
            throw new CacheException("TypedCache requires a concrete POJO model class");
        }
        ModelFactory.validate(type);

        // The lifecycle write lock excludes disk-only writers and asynchronous state callbacks;
        // the cache monitor excludes normal memory/standalone mutations while existing entries
        // are validated and the homogeneous type is published.
        lifecycleLock.writeLock().lock();
        try {
            synchronized (lock) {
                ensureOpen();
                Class<?> currentType = homogeneousType;
                if (currentType != null && currentType != type) {
                    throw new CacheException("Cache is already typed for model class "
                            + currentType.getName());
                }
                if (currentType == null) {
                    Class<?> residentMismatch = memory.firstValueTypeMismatch(type);
                    if (residentMismatch != null) {
                        throw new CacheException("Cannot create TypedCache: resident values include model class "
                                + residentMismatch.getName());
                    }
                    if (standalone.hasActiveDataOrTransitions()) {
                        throw new CacheException("Cannot create TypedCache while standalone data is present or transitioning");
                    }
                    for (KeyState state : keyStates.values()) {
                        Class<?> associatedType = state.modelClass;
                        if (associatedType != null && associatedType != type) {
                            throw new CacheException("Cannot create TypedCache: cache contains model class "
                                    + associatedType.getName());
                        }
                    }
                    homogeneousType = type;
                }
            }
        } finally {
            lifecycleLock.writeLock().unlock();
        }
        return new TypedCache<>(this, type);
    }

    /**
     * Typed facade hit path: the cache-wide insertion contract guarantees the value class.
     */
    <T> T getTyped(String key, Class<T> type) {
        checkBasicLookupArguments(key, type);
        T cachedValue = getMemoryFastTrusted(key);
        if (cachedValue != null) {
            return cachedValue;
        }
        // Misses retain the existing validation and disk-decoding path.
        return get(key, type);
    }

    /**
     * Async equivalent of the homogeneous typed fast path.
     */
    <T> Future<T> getAsyncTyped(String key, Class<T> type) {
        checkBasicLookupArguments(key, type);
        T cachedValue = getMemoryFastTrusted(key);
        if (cachedValue != null) {
            return completedFuture(cachedValue);
        }
        return getAsync(key, type);
    }

    @Override
    public <T> T get(String key, Class<T> type) {
        checkBasicLookupArguments(key, type);
        T cachedValue = getMemoryFast(key, type);
        if (cachedValue != null) {
            return cachedValue;
        }
        validateBasicKeyLength(key);
        ensureOpen();
        if (StandaloneCodec.isStandaloneType(type)
                && (type != Object.class || hasStandaloneKeyOrTransition(key))) {
            return getStandalone(key, type);
        }
        if (!diskPersistenceEnabled) {
            return getMemoryOnlyAfterFastMiss(key, type);
        }
        if (hasStandaloneKeyOrTransition(key)) {
            throw new CacheException("Cache key is associated with standalone data, not " + type.getName());
        }

        // Validation remains ahead of every L2/state lookup, but no longer needs the global
        // cache monitor. Established states can be read directly from the disk tier below.
        Utf8Codec.validateCacheKey(key);
        ModelFactory.ModelMetadata typeMetadata = ModelFactory.metadata(type);
        Object fastDiskResult = tryGetDiskFast(key, type, typeMetadata);
        if (fastDiskResult != DISK_LOOKUP_FALLBACK) {
            return type.cast(fastDiskResult);
        }

        KeyState directState = null;
        File directEntryFile = null;
        Future<T> queuedRead = null;
        long observedVersion = 0L;
        long observedClearVersion = 0L;
        // Hash outside the cache lock unless this key already holds its resolved entry file.
        KeyState existingBeforeLock = keyStates.get(key);
        File precomputedEntryFile = existingBeforeLock == null || existingBeforeLock.entryFile == null
                ? fileStore.fileForKey(key) : null;
        synchronized (lock) {
            ReentrantLock keyLock = keyMutationLock(key);
            keyLock.lock();
            try {
                ensureOpen();
                if (hasStandaloneKeyOrTransition(key)) {
                    throw new CacheException("Cache key is associated with standalone data, not " + type.getName());
                }
                MemoryTier.Entry memoryEntry = memory.peek(key);
                if (memoryEntry != null && memoryEntry.isValid()) {
                    if (memoryEntry.value.getClass() != type) {
                        // Preserve eager model-type validation for a live-key type mismatch.
                        ModelFactory.validate(type);
                        throw new CacheException("Cache key is associated with model class " + memoryEntry.value.getClass().getName());
                    }
                    // Values enter L1 only after key and model validation. Record recency only after
                    // this live entry has passed the exact runtime-class check.
                    memory.recordAccess(memoryEntry);
                    return type.cast(memoryEntry.value);
                }

                KeyState existingState = keyStates.get(key);
                if (existingState != null && existingState.modelClass != null && existingState.modelClass != type) {
                    throw new CacheException("Cache key is associated with model class " + existingState.modelClass.getName());
                }
                if (existingState == null && (!hasPreexistingDiskEntries || clearVersion > 0L)) {
                    return null;
                }

                KeyState state = existingState != null ? existingState : stateForKey(key);
                if (state.tombstone || (!state.diskVisible && !state.diskWritePending)) {
                    cleanupStateIfUnused(key, state);
                    return null;
                }

                // A direct read is safe when this key has no pending write or tombstone. Atomic file
                // replacement lets the read finish against either complete version; the global
                // barrier still excludes clear and capacity eviction. The attempt remains non-blocking.
                if (!state.diskWritePending) {
                    // Capture the path while the key state is protected. This is also
                    // necessary for entries discovered after reopening a persistent cache.
                    if (state.entryFile == null) {
                        setEntryFileLocked(key, state, precomputedEntryFile != null
                                ? precomputedEntryFile : fileStore.fileForKey(key));
                    }
                    if (diskCoordinator.tryAcquireReadLock(state.entryFile)) {
                        directState = state;
                        observedVersion = state.version;
                        observedClearVersion = clearVersion;
                        registerDiskReadLocked(state);
                        directEntryFile = state.entryFile;
                    }
                }
                if (directState == null) {
                    // Keep the fallback lookup under this lock instead of releasing and
                    // immediately reacquiring it in getAsyncValidated().
                    queuedRead = enqueueDiskReadLocked(key, type, state);
                }
            } finally {
                keyLock.unlock();
            }
        }

        if (directState != null) {
            try {
                return loadFromDisk(key, type, typeMetadata, directState, observedVersion, observedClearVersion, directEntryFile, false, true, null);
            } catch (CacheException e) {
                throw e;
            } catch (Throwable failure) {
                throw new CacheException("Cache lookup failed", failure);
            } finally {
                diskCoordinator.releaseReadLock(directEntryFile);
            }
        }

        return awaitLookup(queuedRead);
    }

    @Override
    public <T> Future<T> getAsync(final String key, final Class<T> type) {
        checkBasicLookupArguments(key, type);
        T cachedValue = getMemoryFast(key, type);
        if (cachedValue != null) {
            return completedFuture(cachedValue);
        }
        validateBasicKeyLength(key);
        ensureOpen();
        if (StandaloneCodec.isStandaloneType(type)
                && (type != Object.class || hasStandaloneKeyOrTransition(key))) {
            return completedFuture(getStandalone(key, type));
        }
        if (!diskPersistenceEnabled) {
            return completedFuture(getMemoryOnlyAfterFastMiss(key, type));
        }
        if (hasStandaloneKeyOrTransition(key)) {
            throw new CacheException("Cache key is associated with standalone data, not " + type.getName());
        }
        return getAsyncValidated(key, type);
    }

    private boolean hasStandaloneKeyOrTransition(String key) {
        return standalone.hasKeyOrTransition(key);
    }

    private <T> T getStandalone(String key, Class<T> type) {
        return standalone.get(key, type);
    }

    private <T> T getMemoryOnlyAfterFastMiss(String key, Class<T> type) {
        ensureOpen();
        Utf8Codec.validateCacheKey(key);
        ModelFactory.validate(type);
        if (hasStandaloneKeyOrTransition(key)) {
            throw new CacheException("Cache key is associated with standalone data, not " + type.getName());
        }
        return null;
    }

    private void ensureHomogeneousValueType(Class<?> actualType) {
        Class<?> expectedType = homogeneousType;
        if (expectedType != null && actualType != expectedType) {
            throw new CacheException("Cache is typed for model class " + expectedType.getName()
                    + "; cannot store " + actualType.getName());
        }
    }

    private void ensureHomogeneousLookupType(Class<?> requestedType) {
        Class<?> expectedType = homogeneousType;
        if (expectedType != null && requestedType != expectedType) {
            throw new CacheException("Cache is typed for model class " + expectedType.getName()
                    + "; cannot look up " + requestedType.getName());
        }
    }

    /**
     * Lock-free L1 read path for a homogeneous typed facade. All live values were validated when
     * the facade was created or inserted afterward through the cache-wide type contract.
     */
    @SuppressWarnings("unchecked")
    private <T> T getMemoryFastTrusted(String key) {
        MemoryTier.Entry entry = memory.peek(key);
        if (entry == null) {
            return null;
        }
        ensureOpen();
        // The ConcurrentHashMap lookup is the hit's linearization point. A concurrent remove,
        // replacement, or clear may finish after this lookup; returning the observed value is
        // valid for an overlapping read, so the extra volatile Entry.valid retry is unnecessary.
        memory.recordAccess(entry);
        return (T) entry.value;
    }

    /**
     * Lock-free L1 read path. The final identity check gives a linearization point against
     * concurrent replacement, removal, and clear without taking ClorineCache.lock.
     */
    private <T> T getMemoryFast(String key, Class<T> type) {
        for (; ; ) {
            MemoryTier.Entry entry = memory.peek(key);
            if (entry == null) {
                return null;
            }
            ensureOpen();
            Object rawValue = entry.value;
            if (rawValue.getClass() != type) {
                if (!entry.isValid()) {
                    continue;
                }
                ModelFactory.validate(type);
                if (!entry.isValid()) {
                    continue;
                }
                throw new CacheException("Cache key is associated with model class "
                        + rawValue.getClass().getName());
            }
            if (entry.isValid()) {
                memory.recordAccess(entry);
                @SuppressWarnings("unchecked")
                T value = (T) rawValue;
                return value;
            }
        }
    }

    /**
     * Attempts a direct synchronous L2 read without entering the global cache-state monitor.
     * The per-key state and disk read count are revalidated after acquiring the clear/eviction
     * barrier so a concurrent remove, clear, replacement, or promotion falls back safely.
     *
     * @return the decoded value (or {@code null}) when handled, otherwise the fallback sentinel
     */
    private <T> Object tryGetDiskFast(String key, Class<T> type, ModelFactory.ModelMetadata metadata) {
        final KeyState state;
        final File entryFile;
        final long observedVersion;
        final long observedClearVersion;

        // A lifecycle read section makes reader registration atomic with respect to clear,
        // flush barriers, and close, without holding it during the physical file read.
        state = keyStates.get(key);
        if (state == null) {
            // A fresh or successfully cleared session tracks every live POJO in keyStates.
            return (!hasPreexistingDiskEntries || clearVersion > 0L)
                    ? null : DISK_LOOKUP_FALLBACK;
        }

        observedVersion = state.version;
        observedClearVersion = clearVersion;
        Class<?> associatedClass = state.modelClass;
        if (associatedClass != null && associatedClass != type) {
            throw new CacheException("Cache key is associated with model class " + associatedClass.getName());
        }
        if (!state.diskVisible || state.diskWritePending || state.tombstone) {
            return DISK_LOOKUP_FALLBACK;
        }

        entryFile = state.entryFile;
        if (!diskCoordinator.tryAcquireReadLock(entryFile)) {
            return DISK_LOOKUP_FALLBACK;
        }

        state.diskState.incrementInFlightReads();
        boolean valid = !closed
                && keyStates.get(key) == state
                && state.version == observedVersion
                && clearVersion == observedClearVersion
                && state.diskVisible
                && !state.diskWritePending
                && !state.tombstone
                && (state.modelClass == null || state.modelClass == type)
                && memory.peek(key) == null;
        if (!valid) {
            releaseDiskReadFast(key, state);
            diskCoordinator.releaseReadLock(entryFile);
            return DISK_LOOKUP_FALLBACK;
        }

        try {
            return loadFromDisk(key, type, metadata, state, observedVersion, observedClearVersion,
                    entryFile, false, true, null);
        } catch (CacheException e) {
            throw e;
        } catch (Throwable failure) {
            throw new CacheException("Cache lookup failed", failure);
        } finally {
            diskCoordinator.releaseReadLock(entryFile);
        }
    }

    private static final java.lang.invoke.VarHandle IN_FLIGHT_READ_VIEW;
    static {
        try {
            IN_FLIGHT_READ_VIEW = java.lang.invoke.MethodHandles.lookup()
                    .findVarHandle(KeyState.class, "inFlightRead", DiskReadContext.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    /**
     * Clears a completed read registration only if it still names {@code context}. The CAS
     * never overwrites a newer context installed under the key stripe by a coalescing enqueue.
     */
    private static void clearInFlightReadFast(KeyState state, DiskReadContext<?> context) {
        IN_FLIGHT_READ_VIEW.compareAndSet(state, context, null);
    }

    /**
     * Releases a direct reader without taking the state monitor unless its final release needs cleanup.
     */
    private void releaseDiskReadFast(String key, KeyState state) {
        int remainingReaders = state.diskState.decrementInFlightReads();
        if (remainingReaders == 0 && (!state.diskVisible || state.modelClass == null)) {
            synchronized (lock) {
                ReentrantLock keyLock = keyMutationLock(key);
                keyLock.lock();
                try {
                    cleanupStateIfUnused(key, state);
                } finally {
                    keyLock.unlock();
                }
            }
        }
    }

    private <T> Future<T> getAsyncValidated(final String key, final Class<T> type) {
        ensureOpen();
        Utf8Codec.validateCacheKey(key);
        ModelFactory.validate(type);
        // The async shortcut targets an entirely empty/cleared key-state map. Avoid an
        // additional per-key map probe on populated caches, where it penalizes coalesced hits.
        if ((!hasPreexistingDiskEntries || clearVersion > 0L)
                && keyStates.isEmpty()
                && !hasStandaloneKeyOrTransition(key)) {
            return completedFuture(null);
        }
        synchronized (lock) {
            ReentrantLock keyLock = keyMutationLock(key);
            keyLock.lock();
            try {
                if (hasStandaloneKeyOrTransition(key)) {
                    throw new CacheException("Cache key is associated with standalone data, not " + type.getName());
                }
                MemoryTier.Entry memoryEntry = memory.peek(key);
                if (memoryEntry != null && memoryEntry.isValid()) {
                    if (memoryEntry.value.getClass() != type) {
                        ModelFactory.validate(type);
                        throw new CacheException("Cache key is associated with model class " + memoryEntry.value.getClass().getName());
                    }
                    memory.recordAccess(memoryEntry);
                    return new ImmediateFuture<>(type.cast(memoryEntry.value));
                }

                KeyState existingState = keyStates.get(key);
                if (existingState != null && existingState.modelClass != null && existingState.modelClass != type) {
                    throw new CacheException("Cache key is associated with model class " + existingState.modelClass.getName());
                }
                if (existingState == null && (!hasPreexistingDiskEntries || clearVersion > 0L)) {
                    return completedFuture(null);
                }

                KeyState state = existingState != null ? existingState : stateForKey(key);
                return enqueueDiskReadLocked(key, type, state);
            } finally {
                keyLock.unlock();
            }
        }
    }

    private <T> Future<T> enqueueDiskReadLocked(final String key, final Class<T> type, final KeyState state) {
        diskCoordinator.clearPendingWrite(state.diskState);
        if (state.tombstone || (!state.diskVisible && !state.diskWritePending)) {
            cleanupStateIfUnused(key, state);
            return completedFuture(null);
        }

        final long observedVersion = state.version;
        final long observedClearVersion = clearVersion;
        DiskReadContext<?> existing = state.inFlightRead;
        if (existing != null && existing.matches(type, observedVersion, observedClearVersion)) {
            @SuppressWarnings("unchecked")
            DiskReadContext<T> typedExisting = (DiskReadContext<T>) existing;
            Future<T> joinedWaiter = typedExisting.addWaiter();
            if (joinedWaiter != null) {
                // Same key, type, and cache version already has one queued/running L2 read.
                // Each caller gets an independent Future so cancellation cannot affect peers.
                return joinedWaiter;
            }
        }

        if (state.entryFile == null) {
            // Queued reads are the only path that can release the state lock before
            // resolving this key's deterministic entry path.
            unresolvedEntryFileKeys.add(key);
        }
        registerDiskReadLocked(state);
        DiskReadContext<T> context = new DiskReadContext<>(key, type, state, observedVersion, observedClearVersion);
        DiskReadTask<T> task = new DiskReadTask<>(context, state);
        context.attach(task);
        state.inFlightRead = context;
        Future<T> waiter = context.addWaiter();
        try {
            diskCoordinator.executeRead(key, task);
        } catch (RejectedExecutionException e) {
            task.cancel(false); // done() releases the in-flight read state and removes the registry entry.
            throw new CacheException("Clorine disk queue is full; lookup was not accepted", e);
        }
        return waiter;
    }

    private <T> T awaitLookup(Future<T> future) {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CacheException("Interrupted while waiting for cache lookup", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof CacheException) {
                throw (CacheException) cause;
            }
            throw new CacheException("Cache lookup failed", cause);
        }
    }

    private <T> T loadFromDiskWithReadLock(String key, Class<T> type, KeyState state, long observedVersion, long observedClearVersion, DiskReadContext<?> context) throws InterruptedException {
        // Resolve the deterministic entry path once and retain it on KeyState. The previous
        // queued-read path hashed the key and allocated a new File on every L2 read, even after
        // the state already held the exact same path. In-flight read ownership keeps this state
        // alive while the lock is released below.
        File entryFile = state.entryFile;
        if (entryFile == null) {
            synchronized (lock) {
                ReentrantLock keyLock = keyMutationLock(key);
                keyLock.lock();
                try {
                    if (state.entryFile == null) {
                        setEntryFileLocked(key, state, fileStore.fileForKey(key));
                    }
                    entryFile = state.entryFile;
                } finally {
                    keyLock.unlock();
                }
            }
        }

        // Normal reads use only the global clear/eviction barrier; atomic replacement preserves
        // complete-file visibility for independent entry mutations.
        diskCoordinator.acquireReadLockInterruptibly(entryFile);
        try {
            return loadFromDisk(key, type, null, state, observedVersion, observedClearVersion,
                    entryFile, true, context != null, context);
        } finally {
            diskCoordinator.releaseReadLock(entryFile);
        }
    }

    /**
     * Must be called while holding {@code lock}.
     */
    private void registerDiskReadLocked(KeyState state) {
        state.diskState.incrementInFlightReads();
    }

    private void releaseDiskReadLocked(String key, KeyState state) {
        state.diskState.decrementInFlightReads();
        cleanupStateIfUnused(key, state);
    }

    @Override
    public void remove(final String key) {
        Utf8Codec.validateCacheKey(key);
        removeUnderStateLock(key);
    }

    private void removeUnderStateLock(final String key) {
        for (; ; ) {
            if (standalone.removeIfPresent(key)) {
                return;
            }
            // Hash outside the cache lock unless this key already holds its resolved entry file.
            File precomputedEntryFile = null;
            if (diskPersistenceEnabled) {
                KeyState existingBeforeLock = keyStates.get(key);
                if (existingBeforeLock == null || existingBeforeLock.entryFile == null) {
                    precomputedEntryFile = fileStore.fileForKey(key);
                }
            }
            synchronized (lock) {
                ReentrantLock keyLock = diskPersistenceEnabled ? keyMutationLock(key) : null;
                if (keyLock != null) {
                    keyLock.lock();
                }
                try {
                    ensureOpen();
                    // A standalone put may have won the race after the lock-free snapshot check.
                    // Retry its removal only after releasing the global state monitor.
                    if (standalone.hasCurrentKey(key)) {
                        continue;
                    }
                    if (!diskPersistenceEnabled) {
                        removeMemoryLocked(key);
                        return;
                    }
                    final KeyState existingState = keyStates.get(key);
                    if (existingState == null && !hasPreexistingDiskEntries && pendingOrFailedClears == 0L) {
                        // No startup file can exist and every POJO created in this session is tracked.
                        removeMemoryLocked(key);
                        return;
                    }
                    final KeyState state = existingState != null ? existingState : stateForKey(key);
                    if (!state.diskVisible && !state.diskWritePending && !state.tombstone && state.diskSize == 0L) {
                        removeMemoryLocked(key);
                        state.modelClass = null;
                        state.lastReadRefreshMillis = 0L;
                        state.diskSize = 0L;
                        cleanupStateIfUnused(key, state);
                        return;
                    }
                    if (state.entryFile == null) {
                        setEntryFileLocked(key, state, precomputedEntryFile != null
                                ? precomputedEntryFile : fileStore.fileForKey(key));
                    }
                    final File entryFile = state.entryFile;
                    final long acceptedVersion = state.version + 1L;
                    boolean previousDiskVisible = state.diskVisible;
                    boolean previousTombstone = state.tombstone;
                    // Stop new lock-free readers before the delete task can observe a zero count.
                    state.tombstone = true;
                    state.diskVisible = false;
                    try {
                        enqueueDeleteMutationLocked("remove cache entry", key, state, entryFile, acceptedVersion);
                    } catch (CacheException e) {
                        state.diskVisible = previousDiskVisible;
                        state.tombstone = previousTombstone;
                        cleanupStateIfUnused(key, state);
                        throw e;
                    }

                    diskCoordinator.clearPendingWrite(state.diskState);
                    removeMemoryLocked(key);
                    state.modelClass = null;
                    state.lastReadRefreshMillis = 0L;
                    state.diskVisible = false;
                    state.diskWritePending = false;
                    state.tombstone = true;
                    state.diskSize = -1L;
                    state.version = acceptedVersion;
                    return;
                } finally {
                    if (keyLock != null) {
                        keyLock.unlock();
                    }
                }
            }
        }
    }

    @Override
    public void clear() {
        lifecycleLock.writeLock().lock();
        try {
            clearUnderLifecycleWriteLock();
        } finally {
            lifecycleLock.writeLock().unlock();
        }
    }

    private void clearUnderLifecycleWriteLock() {
        synchronized (lock) {
            ensureOpen();
            if (!diskPersistenceEnabled) {
                standalone.clearMemoryOnlyLocked();
                memory.setMaxBytes(maxMemoryBytes);
                memory.clear();
                return;
            }
            final long acceptedSnapshotVersion = standalone.nextSnapshotVersionLocked();
            final long acceptedClearVersion = clearVersion + 1L;
            // Queue acceptance must precede cache-visible state changes. The completion callback
            // may start immediately, but it cannot enter this state monitor until publication ends.
            diskCoordinator.enqueueClear(standaloneFile, result -> {
                // The clear barrier parks all disk workers, but producers may already be
                // accepting post-clear writes. Exclude their state publication while the
                // callback reconciles every currently tracked key so a weakly consistent
                // ConcurrentHashMap iteration cannot miss a newly created disk state.
                lifecycleLock.writeLock().lock();
                try {
                    synchronized (lock) {
                        if (result.succeeded()) {
                            hasPreexistingDiskEntries = false;
                            // This successful barrier also covers any earlier failed clears.
                            // Preserve only clear requests accepted after this barrier.
                            pendingOrFailedClears = Math.max(0L, clearVersion - acceptedClearVersion);
                            standalone.onDiskClearSucceededLocked(acceptedSnapshotVersion);
                        }
                        long knownSize = result.succeeded() ? 0L : -1L;
                        for (KeyState state : keyStates.values()) {
                            state.diskSize = knownSize;
                            diskCoordinator.setWorkerDiskSize(state.diskState, knownSize);
                        }
                    }
                } finally {
                    lifecycleLock.writeLock().unlock();
                }
            });
            pendingOrFailedClears++;
            standalone.finishDiskClearLocked(acceptedSnapshotVersion);
            memory.setMaxBytes(maxMemoryBytes);
            memory.clear();
            clearVersion = acceptedClearVersion;
            Iterator<Map.Entry<String, KeyState>> iterator = keyStates.entrySet().iterator();
            while (iterator.hasNext()) {
                Map.Entry<String, KeyState> entry = iterator.next();
                KeyState state = entry.getValue();
                long nextVersion = state.version + 1L;
                state.modelClass = null;
                state.lastReadRefreshMillis = 0L;
                state.diskVisible = false;
                state.diskWritePending = false;
                diskCoordinator.clearPendingWrite(state.diskState);
                state.tombstone = false;
                // Clear is asynchronous and may fail partway through; keep the size unknown
                // until a later operation confirms deletion or replaces the entry.
                state.diskSize = -1L;
                // Publish each invalidated key version only after its visibility fields change.
                state.version = nextVersion;
                if (state.diskState.inFlightReads == 0) {
                    removeStateIndexesLocked(entry.getKey(), state);
                    iterator.remove();
                }
            }
        }
    }

    @Override
    public Future<Void> flushAsync() {
        synchronized (lock) {
            ensureOpen();
            if (!diskPersistenceEnabled) {
                return completedFuture(null);
            }
            // POJO mutations linearize at worker-queue acceptance. Per-worker FIFO barriers
            // therefore include every write accepted before this call and exclude later writes;
            // the state monitor still freezes the standalone snapshot at the same boundary.
            Future<Void> flush = diskCoordinator.flushAsync();
            // Freeze the exact flush boundary immediately. Later mutations are captured in
            // this snapshot's sparse undo layer rather than cloning the full namespace map.
            standalone.pinPendingSnapshotLocked();
            return flush;
        }
    }

    @Override
    public void close() {
        lifecycleLock.writeLock().lock();
        try {
            synchronized (lock) {
                if (!closed) {
                    closed = true;
                    if (!diskPersistenceEnabled) {
                        return;
                    }
                    diskCoordinator.shutdown();
                } else if (!diskPersistenceEnabled) {
                    return;
                }
            }
        } finally {
            lifecycleLock.writeLock().unlock();
        }
        try {
            diskCoordinator.awaitTermination();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CacheException("Interrupted while closing Clorine", e);
        }

        // Synchronous L2 reads execute outside the worker queue. Drain them before close returns.
        diskCoordinator.awaitActiveReaders();
    }

    private void refreshReadTimeIfCurrent(String key, KeyState state, File entryFile, long observedVersion, long observedClearVersion) {
        long lastRefresh = state.lastReadRefreshMillis;
        if (lastRefresh > 0L && System.currentTimeMillis() - lastRefresh < FileStore.DISK_READ_REFRESH_MILLIS) {
            return;
        }
        // The per-state monitor serializes concurrent refreshes for this key; the global cache
        // monitor is not involved, so an occasional filesystem refresh never blocks L1 traffic.
        synchronized (state) {
            long currentRefresh = state.lastReadRefreshMillis;
            if (currentRefresh > 0L && System.currentTimeMillis() - currentRefresh < FileStore.DISK_READ_REFRESH_MILLIS) {
                return;
            }
            final long previousRefreshMillis;
            lifecycleLock.readLock().lock();
            ReentrantLock keyLock = keyMutationLock(key);
            keyLock.lock();
            try {
                if (keyStates.get(key) != state || state.version != observedVersion || clearVersion != observedClearVersion) {
                    return;
                }
                previousRefreshMillis = state.lastReadRefreshMillis;
            } finally {
                keyLock.unlock();
                lifecycleLock.readLock().unlock();
            }

            long refreshedMillis = fileStore.refreshReadTime(entryFile, previousRefreshMillis);
            if (refreshedMillis != previousRefreshMillis) {
                lifecycleLock.readLock().lock();
                keyLock.lock();
                try {
                    if (keyStates.get(key) == state && state.version == observedVersion && clearVersion == observedClearVersion) {
                        state.lastReadRefreshMillis = refreshedMillis;
                    }
                } finally {
                    keyLock.unlock();
                    lifecycleLock.readLock().unlock();
                }
            }
        }
    }

    private <T> T loadFromDisk(String key, Class<T> type, ModelFactory.ModelMetadata metadata,
                               KeyState state, long observedVersion, long observedClearVersion,
                               File directEntryFile, boolean checkTombstoneOnEntry,
                               boolean releaseInFlightRead, DiskReadContext<?> readContext) {
        releaseInFlightRead = releaseInFlightRead || readContext != null;
        boolean inFlightReadReleased = false;
        try {
            final File entryFile;
            if (directEntryFile != null) {
                // Both the synchronous and queued callers resolved this stable path while
                // holding the cache lock. Queued reads still recheck visibility after waiting
                // for the global barrier because a pending mutation may have changed the state.
                if (checkTombstoneOnEntry) {
                    if (state.tombstone || (!state.diskVisible && !state.diskWritePending)) {
                        return null;
                    }
                    if (readContext != null && memory.peek(key) != null) {
                        Object hit = tryHitPromotedMemoryLocked(
                                key, type, state, observedVersion, observedClearVersion);
                        if (hit != DISK_LOOKUP_FALLBACK) {
                            return type.cast(hit);
                        }
                    }
                }
                entryFile = directEntryFile;
            } else {
                entryFile = resolveEntryFileLocked(key, state, checkTombstoneOnEntry);
                if (entryFile == null) {
                    return null;
                }
            }

            final EntryFileIO.PayloadBuffer payload;
            try {
                payload = fileStore.readPayloadBuffer(entryFile, key, diskCoordinator);
            } catch (IOException e) {
                throw new CacheException("Unable to read cache entry for key", e);
            }
            if (payload == null) {
                markDiskUnavailable(key, state, observedVersion, observedClearVersion, releaseInFlightRead, readContext);
                inFlightReadReleased = releaseInFlightRead;
                return null;
            }

            // Share one metadata resolution between construction and field decoding. The
            // synchronous L2 path passes the metadata resolved by its caller's validation.
            ModelFactory.ModelMetadata modelMetadata = metadata != null ? metadata : ModelFactory.metadata(type);
            T model = ModelFactory.instantiate(type, modelMetadata);
            try {
                PayloadCodec.decodeInto(payload.data, payload.offset, payload.length, model, modelMetadata);
            } catch (PayloadCodec.PayloadFormatException e) {
                diskCoordinator.discardInvalidEntry(entryFile, key, payload);
                markDiskUnavailable(key, state, observedVersion, observedClearVersion, releaseInFlightRead, readContext);
                inFlightReadReleased = releaseInFlightRead;
                return null;
            }

            // The volatile timestamp makes the common case lock-free. The per-key monitor
            // coordinates only the occasional filesystem timestamp refresh, not every hit.
            refreshReadTimeIfCurrent(key, state, entryFile, observedVersion, observedClearVersion);

            if (tryCompleteLargeL2ReadFast(key, type, state, payload.length, releaseInFlightRead, readContext)) {
                inFlightReadReleased = true;
                return model;
            }

            promoteAndReleaseAfterDiskRead(key, type, state, observedVersion, observedClearVersion,
                    model, payload.length, releaseInFlightRead, readContext);
            inFlightReadReleased = releaseInFlightRead;
            return model;
        } finally {
            // Error/exception exits still release the in-flight reader exactly once.
            if (releaseInFlightRead && !inFlightReadReleased) {
                synchronized (lock) {
                    ReentrantLock keyLock = keyMutationLock(key);
                    keyLock.lock();
                    try {
                        releaseDiskReadLocked(key, state, readContext);
                    } finally {
                        keyLock.unlock();
                    }
                }
            }
        }
    }

    private <T> Object tryHitPromotedMemoryLocked(String key, Class<T> type, KeyState state,
                                                  long observedVersion, long observedClearVersion) {
        synchronized (lock) {
            ReentrantLock keyLock = keyMutationLock(key);
            keyLock.lock();
            try {
                if (state.tombstone || (!state.diskVisible && !state.diskWritePending)) {
                    return null;
                }
                if (keyStates.get(key) == state
                        && state.version == observedVersion
                        && clearVersion == observedClearVersion) {
                    MemoryTier.Entry memoryEntry = memory.peek(key);
                    if (memoryEntry != null && memoryEntry.isValid()) {
                        if (memoryEntry.value.getClass() != type) {
                            throw new CacheException("Cache key is associated with model class "
                                    + memoryEntry.value.getClass().getName());
                        }
                        memory.recordAccess(memoryEntry);
                        return memoryEntry.value;
                    }
                }
                return DISK_LOOKUP_FALLBACK;
            } finally {
                keyLock.unlock();
            }
        }
    }

    private File resolveEntryFileLocked(String key, KeyState state, boolean checkTombstoneOnEntry) {
        synchronized (lock) {
            ReentrantLock keyLock = keyMutationLock(key);
            keyLock.lock();
            try {
                if (checkTombstoneOnEntry && (state.tombstone || (!state.diskVisible && !state.diskWritePending))) {
                    return null;
                }
                if (state.entryFile == null) {
                    setEntryFileLocked(key, state, fileStore.fileForKey(key));
                }
                return state.entryFile;
            } finally {
                keyLock.unlock();
            }
        }
    }

    /**
     * Completes large L2-only reads without the global cache monitor once the model type is known.
     * Returns {@code true} when the read has been fully released.
     */
    private boolean tryCompleteLargeL2ReadFast(String key, Class<?> type, KeyState state,
                                                int payloadLength, boolean releaseInFlightRead,
                                                DiskReadContext<?> readContext) {
        if (!releaseInFlightRead || payloadLength <= memory.maxBytes()) {
            return false;
        }
        if (readContext == null) {
            KeyState current = keyStates.get(key);
            if (current != state) {
                releaseDiskReadFast(key, state);
                return true;
            }
            Class<?> associatedClass = state.modelClass;
            if (associatedClass != null) {
                if (associatedClass != type) {
                    throw new CacheException("Cache key is associated with model class " + associatedClass.getName());
                }
                releaseDiskReadFast(key, state);
                return true;
            }
            return false;
        }
        if (state.modelClass == type) {
            readContext.markReleased();
            clearInFlightReadFast(state, readContext);
            releaseDiskReadFast(key, state);
            return true;
        }
        return false;
    }

    private <T> void promoteAndReleaseAfterDiskRead(String key, Class<T> type, KeyState state,
                                                    long observedVersion, long observedClearVersion,
                                                    T model, int payloadLength,
                                                    boolean releaseInFlightRead,
                                                    DiskReadContext<?> readContext) {
        synchronized (lock) {
            ReentrantLock keyLock = keyMutationLock(key);
            keyLock.lock();
            try {
                // A typed() transition may have completed while this disk read was in flight.
                // Revalidate under the same monitor used to publish the homogeneous type.
                ensureHomogeneousLookupType(type);
                KeyState current = keyStates.get(key);
                boolean unchanged = current == state && state.version == observedVersion && clearVersion == observedClearVersion;
                if (current == state && state.modelClass != null && state.modelClass != type) {
                    throw new CacheException("Cache key is associated with model class " + state.modelClass.getName());
                }
                if (unchanged) {
                    state.modelClass = type;
                    if (payloadLength <= memory.maxBytes()) {
                        putMemoryLocked(key, model, payloadLength);
                    }
                }
                if (releaseInFlightRead) {
                    // Fold read completion into the promotion lock for both sync and async L2.
                    releaseDiskReadLocked(key, state, readContext);
                }
            } finally {
                keyLock.unlock();
            }
        }
    }

    /**
     * Performs null checks before the L1 fast path. Key-length validation is deferred
     * until a miss because invalid-length keys cannot be resident in MemoryTier.
     */
    private static void checkBasicLookupArguments(String key, Class<?> type) {
        if (key == null) {
            throw new CacheException("Cache key must not be null");
        }
        if (type == null) {
            // Preserve the established key-before-type exception precedence for invalid keys.
            validateBasicKeyLength(key);
            throw new CacheException("Model type must not be null");
        }
    }

    private static void validateBasicKeyLength(String key) {
        int length = key.length();
        if (length == 0) {
            throw new CacheException("Cache key must not be empty");
        }
        // A well-formed UTF-16 string uses at least one UTF-8 byte per code unit
        // (a surrogate pair uses four bytes for two code units), so a longer string
        // cannot satisfy the 1,024-byte key limit.
        if (length > 1024) {
            throw new CacheException("Cache key exceeds 1,024 UTF-8 bytes");
        }
    }

    /**
     * Must be called while holding the key's mutation stripe.
     */
    private KeyState stateForKey(String key) {
        KeyState state = keyStates.get(key);
        if (state == null) {
            state = new KeyState();
            boolean mayHavePriorFile = hasPreexistingDiskEntries || pendingOrFailedClears > 0L;
            state.diskVisible = hasPreexistingDiskEntries && clearVersion == 0L;
            if (mayHavePriorFile) {
                state.diskSize = -1L;
                diskCoordinator.setWorkerDiskSize(state.diskState, -1L);
            }
            keyStates.put(key, state);
        }
        return state;
    }

    /**
     * Must be called while holding the key's mutation stripe.
     */
    private void setEntryFileLocked(String key, KeyState state, File entryFile) {
        if (state.entryFile == null) {
            state.entryFile = entryFile;
            unresolvedEntryFileKeys.remove(key);
            keyByFile.put(entryFile, key);
        }
    }

    /**
     * Must be called while holding the key's mutation stripe, before removing a key state.
     */
    private void removeStateIndexesLocked(String key, KeyState state) {
        if (state.entryFile == null) {
            unresolvedEntryFileKeys.remove(key);
        } else {
            keyByFile.remove(state.entryFile, key);
        }
    }

    /**
     * Must be called while holding the key's mutation stripe.
     */
    private void cleanupStateIfUnused(String key, KeyState state) {
        if (state.diskState.inFlightReads != 0 || state.diskWritePending || state.tombstone
                || (state.diskVisible && state.modelClass != null) || memory.containsKey(key)) {
            return;
        }
        state.modelClass = null;
        if (keyStates.get(key) == state) {
            removeStateIndexesLocked(key, state);
            keyStates.remove(key);
        }
    }

    private void markDiskUnavailable(String key, KeyState state, long observedVersion, long observedClearVersion, boolean releaseInFlightRead, DiskReadContext<?> readContext) {
        synchronized (lock) {
            ReentrantLock keyLock = keyMutationLock(key);
            keyLock.lock();
            try {
                if (keyStates.get(key) == state) {
                    diskCoordinator.setWorkerDiskSize(state.diskState, -1L);
                }
                if (keyStates.get(key) == state && state.version == observedVersion && clearVersion == observedClearVersion) {
                    state.diskVisible = false;
                    state.diskWritePending = false;
                    state.lastReadRefreshMillis = 0L;
                    // Invalid-file cleanup is best effort; a failed delete leaves size unknown.
                    state.diskSize = -1L;
                    cleanupStateIfUnused(key, state);
                }
                if (releaseInFlightRead) {
                    releaseDiskReadLocked(key, state, readContext);
                }
            } finally {
                keyLock.unlock();
            }
        }
    }

    /**
     * Must be called while holding {@code lock}.
     */
    private void releaseDiskReadLocked(String key, KeyState state, DiskReadContext<?> readContext) {
        if (readContext != null) {
            readContext.releaseLocked();
        } else {
            releaseDiskReadLocked(key, state);
        }
    }

    private void markDiskEvicted(String key) {
        lifecycleLock.readLock().lock();
        ReentrantLock keyLock = keyMutationLock(key);
        keyLock.lock();
        try {
            KeyState state = keyStates.get(key);
            if (state != null) {
                // A White accepted after the eviction-producing write may still be queued.
                // Keep its pending flag and type association until that write completes.
                state.diskVisible = false;
                state.lastReadRefreshMillis = 0L;
                state.tombstone = false;
                state.diskSize = 0L;
                diskCoordinator.setWorkerDiskSize(state.diskState, 0L);
                cleanupStateIfUnused(key, state);
            }
        } finally {
            keyLock.unlock();
            lifecycleLock.readLock().unlock();
        }
    }

    private String findKeyForEvictedFile(File evictedFile) {
        String knownKey = keyByFile.get(evictedFile);
        if (knownKey != null || unresolvedEntryFileKeys.isEmpty()) {
            return knownKey;
        }
        // Only unresolved states need deterministic path reconstruction. This is a rare
        // transient case (for example, a queued read has not resolved its path yet).
        for (String unresolvedKey : unresolvedEntryFileKeys) {
            if (fileStore.fileForKey(unresolvedKey).equals(evictedFile)) {
                return unresolvedKey;
            }
        }
        return null;
    }


    /**
     * Must be called while holding {@code lock}.
     */
    private void updateMemoryCapacityLocked(long capacityBytes) {
        memory.setMaxBytes(capacityBytes, diskPersistenceEnabled ? memoryEvictionCleanup : null);
    }

    /**
     * Must be called while holding {@code lock}.
     */
    private void putMemoryLocked(String key, Object value, long weight) {
        memory.putValue(key, value, weight, diskPersistenceEnabled ? memoryEvictionCleanup : null);
    }

    /**
     * Must be called while holding {@code lock} after the evicted entry leaves MemoryTier.
     */
    private void cleanupEvictedMemoryKeyLocked(String evictedKey) {
        KeyState evictedState = keyStates.get(evictedKey);
        if (evictedState == null || evictedState.diskState.inFlightReads != 0
                || evictedState.diskWritePending || evictedState.tombstone
                || (evictedState.diskVisible && evictedState.modelClass != null)) {
            // A live disk transition publishes its volatile flag changes before checking
            // memory.containsKey() in cleanupStateIfUnused(). MemoryTier removes the entry from
            // its ConcurrentHashMap before this callback, so the two checks cannot both miss the
            // transition. A committed disk-visible POJO is intentionally retained for L2 reads.
            // Avoid taking a second stripe lock for state that cannot be removed yet.
            return;
        }

        ReentrantLock keyLock = keyMutationLock(evictedKey);
        keyLock.lock();
        try {
            // Re-read under the stripe: a disk transition may have changed this state after the
            // optimistic retention check above.
            KeyState currentState = keyStates.get(evictedKey);
            if (currentState != null) {
                cleanupStateIfUnused(evictedKey, currentState);
            }
        } finally {
            keyLock.unlock();
        }
    }

    /**
     * Must be called while holding {@code lock}.
     */
    private void removeMemoryLocked(String key) {
        memory.removeEntry(key);
    }

    private static <T> Future<T> completedFuture(T value) {
        return new ImmediateFuture<>(value);
    }

    /**
     * Must be called while holding {@code lock}; queue acceptance precedes visible state changes.
     */
    private void enqueueDeleteMutationLocked(final String operation, final String key, final KeyState state, final File entryFile, final long acceptedVersion) {
        diskCoordinator.enqueueDelete(key, operation, entryFile, state.diskState, true, result -> {
            lifecycleLock.readLock().lock();
            ReentrantLock keyLock = keyMutationLock(key);
            keyLock.lock();
            try {
                if (result.succeeded() && keyStates.get(key) == state && state.version == acceptedVersion) {
                    state.diskVisible = false;
                    state.diskWritePending = false;
                    state.tombstone = false;
                    state.diskSize = 0L;
                    cleanupStateIfUnused(key, state);
                }
            } finally {
                keyLock.unlock();
                lifecycleLock.readLock().unlock();
            }
        });
    }

    private void ensureOpen() {
        if (closed) {
            throw new CacheException("Clorine cache is closed");
        }
    }

    /**
     * Callable state shared with DiskReadTask so release occurs before Future completion.
     */
    protected final class DiskReadContext<T> implements Callable<T> {
        private final String key;
        private final Class<T> type;
        private final KeyState state;
        private final long observedVersion;
        private final long observedClearVersion;
        // These lifecycle flags stay off the global cache lock on the normal task path.
        private volatile boolean runStarted;
        private volatile boolean released;
        /**
         * Intrusive waiter list: no list allocation for the usual one-request case.
         */
        private DiskReadWaiter<T> waitersHead;
        private DiskReadWaiter<T> waitersTail;
        private boolean cancellationRequested;
        private DiskReadTask<T> task;

        DiskReadContext(String key, Class<T> type, KeyState state, long observedVersion, long observedClearVersion) {
            this.key = key;
            this.type = type;
            this.state = state;
            this.observedVersion = observedVersion;
            this.observedClearVersion = observedClearVersion;
        }

        boolean matches(Class<?> requestedType, long requestedVersion, long requestedClearVersion) {
            return type == requestedType && observedVersion == requestedVersion
                    && observedClearVersion == requestedClearVersion;
        }

        synchronized void attach(DiskReadTask<T> diskTask) {
            task = diskTask;
        }

        synchronized Future<T> addWaiter() {
            if (cancellationRequested || task == null || task.isDone()) {
                return null;
            }
            DiskReadWaiter<T> waiter = new DiskReadWaiter<>(this);
            if (waitersTail == null) {
                waitersHead = waiter;
            } else {
                waitersTail.next = waiter;
            }
            waitersTail = waiter;
            return waiter;
        }

        void removeWaiter(DiskReadWaiter<T> waiter, boolean mayInterruptIfRunning) {
            DiskReadTask<T> cancelTask = null;
            synchronized (this) {
                DiskReadWaiter<T> previous = null;
                DiskReadWaiter<T> current = waitersHead;
                while (current != null && current != waiter) {
                    previous = current;
                    current = current.next;
                }
                if (current != null) {
                    if (previous == null) {
                        waitersHead = current.next;
                    } else {
                        previous.next = current.next;
                    }
                    if (waitersTail == current) {
                        waitersTail = previous;
                    }
                    current.next = null;
                    if (waitersHead == null && !cancellationRequested && task != null && !task.isDone()) {
                        cancellationRequested = true;
                        cancelTask = task;
                    }
                }
            }
            // FutureTask.done() enters ClorineCache.lock; never call it while holding this monitor.
            if (cancelTask != null) {
                cancelTask.cancel(mayInterruptIfRunning);
            }
        }

        void completeWaiters(DiskReadTask<T> completedTask) {
            final DiskReadWaiter<T> targets;
            synchronized (this) {
                targets = waitersHead;
                waitersHead = null;
                waitersTail = null;
            }

            try {
                T value = completedTask.get();
                completeWaiterChain(targets, value, null);
            } catch (CancellationException e) {
                cancelWaiterChain(targets);
            } catch (ExecutionException e) {
                completeWaiterChain(targets, null, e.getCause());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                completeWaiterChain(targets, null, e);
            }
        }

        private void completeWaiterChain(DiskReadWaiter<T> first, T value, Throwable failure) {
            DiskReadWaiter<T> current = first;
            while (current != null) {
                DiskReadWaiter<T> next = current.next;
                current.next = null;
                if (failure == null) {
                    current.complete(value);
                } else {
                    current.fail(failure);
                }
                current = next;
            }
        }

        private void cancelWaiterChain(DiskReadWaiter<T> first) {
            DiskReadWaiter<T> current = first;
            while (current != null) {
                DiskReadWaiter<T> next = current.next;
                current.next = null;
                current.cancel(false);
                current = next;
            }
        }

        @Override
        public T call() throws Exception {
            try {
                return loadFromDiskWithReadLock(key, type, state, observedVersion, observedClearVersion, this);
            } finally {
                release();
            }
        }

        void markRunStarted() {
            runStarted = true;
        }

        void releaseIfNotRunStarted() {
            if (!runStarted) {
                release();
            }
        }

        void releaseIfNotReleased() {
            if (!released) {
                release();
            }
        }

        private void release() {
            if (!released) {
                synchronized (lock) {
                    ReentrantLock keyLock = keyMutationLock(key);
                    keyLock.lock();
                    try {
                        releaseLocked();
                    } finally {
                        keyLock.unlock();
                    }
                }
            }
        }

        private void releaseLocked() {
            if (!released) {
                released = true;
                clearInFlightReadFast(state, this);
                releaseDiskReadLocked(key, state);
            }
        }

        /**
         * Marks this read as released on behalf of the lock-free L2-only completion path,
         * whose caller decrements the reader count itself.
         */
        void markReleased() {
            released = true;
        }
    }

    /**
     * One caller's Future view; cancellation does not affect other waiters.
     */
    private final class DiskReadWaiter<T> extends FutureTask<T> {
        private final DiskReadContext<T> context;
        private DiskReadWaiter<T> next;

        DiskReadWaiter(DiskReadContext<T> context) {
            super(() -> null);
            this.context = context;
        }

        void complete(T value) {
            set(value);
        }

        void fail(Throwable failure) {
            setException(failure);
        }

        @Override
        public void run() {
            // Waiter futures are completed only by their shared physical read.
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            boolean cancelled = super.cancel(mayInterruptIfRunning);
            if (cancelled) {
                context.removeWaiter(this, mayInterruptIfRunning);
            }
            return cancelled;
        }
    }

    /**
     * One FutureTask plus its callable context owns a physical async disk read. Its result is
     * published to all independent waiter futures after lifecycle state and registry cleanup.
     */
    private final class DiskReadTask<T> extends FutureTask<T> {
        private final DiskReadContext<T> context;
        private final KeyState state;

        DiskReadTask(DiskReadContext<T> context, KeyState state) {
            super(context);
            this.context = context;
            this.state = state;
        }

        @Override
        public void run() {
            context.markRunStarted();
            try {
                super.run();
            } finally {
                // Also handles cancellation after run() starts but before call() begins.
                context.releaseIfNotReleased();
            }
        }

        @Override
        protected void done() {
            // A queued task canceled before run() will never enter its Callable.
            context.releaseIfNotRunStarted();
            // The volatile context reference lets an already-cleared registration skip the
            // monitor and stripe lock entirely on the completion path. The CAS retry clears a
            // stale registration without a lock; a newer context is never overwritten.
            if (state.inFlightRead == context) {
                clearInFlightReadFast(state, context);
                if (state.inFlightRead == context) {
                    synchronized (lock) {
                        ReentrantLock keyLock = keyMutationLock(context.key);
                        keyLock.lock();
                        try {
                            clearInFlightReadFast(state, context);
                        } finally {
                            keyLock.unlock();
                        }
                    }
                }
            }
            context.completeWaiters(this);
        }
    }

    /**
     * Allocation-light Future for values already available on the calling thread.
     */
    private record ImmediateFuture<T>(T value) implements Future<T> {

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return false;
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public boolean isDone() {
            return true;
        }

        @Override
        public T get() {
            return value;
        }

        @Override
        public T get(long timeout, TimeUnit unit) {
            if (unit == null) {
                throw new NullPointerException("unit");
            }
            return value;
        }
    }

    private static final class KeyState {
        private volatile long version;
        /**
         * Guarded by the key's mutation stripe; volatile so completed reads skip its lock.
         */
        private volatile ClorineCache.DiskReadContext<?> inFlightRead;
        private volatile File entryFile;
        /**
         * Exact known on-disk size, or -1 when an earlier mutation/reopen makes it unknown.
         */
        private long diskSize = 0L;
        /**
         * Worker-owned physical disk metadata, separate from cache-visible consistency state.
         */
        private final DiskCoordinator.EntryState diskState = new DiskCoordinator.EntryState();
        private volatile long lastReadRefreshMillis;
        private volatile Class<?> modelClass;
        private volatile boolean diskVisible;
        private volatile boolean diskWritePending;
        private volatile boolean tombstone;
    }
}

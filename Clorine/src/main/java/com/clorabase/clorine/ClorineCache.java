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

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Coordinates cache-visible state; L1 hits bypass the state monitor through MemoryTier.
 */
final class ClorineCache implements Cache {
    private final Object lock = new Object();
    private final long maxMemoryBytes;
    private final long maxDiskBytes;
    private final boolean diskPersistenceEnabled;
    private final FileStore fileStore;
    private final DiskCoordinator diskCoordinator;
    private final StandaloneFile standaloneFile;

    private final MemoryTier memory;
    /** All standalone values and user maps share this single logical namespace. */
    /** Immutable-by-convention snapshots permit lock-free namespace checks on POJO hot paths. */
    private volatile Map<String, Object> standaloneValues = new HashMap<String, Object>();
    /** Removed standalone keys remain reserved until the corresponding file snapshot is durable. */
    private final Map<String, Long> pendingStandaloneTransitions = new HashMap<String, Long>();
    private volatile Set<String> pendingStandaloneTransitionKeys = Collections.emptySet();
    private long standaloneSnapshotVersion;
    /** Serialized bytes reserved by the always-resident standalone namespace. */
    private long standaloneMemoryBytes;
    private final Map<String, KeyState> keyStates = new HashMap<String, KeyState>();
    private long clearVersion;
    private volatile boolean closed;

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
            throw new CacheException("ClorineConfig must not be null");
        }
        if (diskPersistenceEnabled && directory == null) {
            throw new CacheException("Cache directory must not be null");
        }
        this.maxMemoryBytes = config.maxMemoryBytes();
        this.memory = new MemoryTier(maxMemoryBytes);
        this.diskPersistenceEnabled = diskPersistenceEnabled;
        this.maxDiskBytes = diskPersistenceEnabled ? config.maxDiskBytes() : 0L;

        if (diskPersistenceEnabled) {
            try {
                this.fileStore = new FileStore(directory);
                this.standaloneFile = new StandaloneFile(directory, new File(directory, "temporary"));
                Map<String, Object> restoredStandaloneValues = this.standaloneFile.read();
                byte[] standalonePayload = StandaloneCodec.encodeMap(restoredStandaloneValues);
                if (standalonePayload.length > maxMemoryBytes) {
                    throw new IOException("standalone.clor exceeds the configured memory capacity");
                }
                this.standaloneMemoryBytes = restoredStandaloneValues.isEmpty() ? 0L : standalonePayload.length;
                this.memory.setMaxBytes(maxMemoryBytes - standaloneMemoryBytes);
                if (StandaloneFile.completeFileSize(standalonePayload.length) > maxDiskBytes) {
                    throw new IOException("standalone.clor exceeds the configured disk capacity");
                }
                this.fileStore.initializeDiskUsage(maxDiskBytes, this.standaloneFile.length());
                this.standaloneValues = new HashMap<String, Object>(restoredStandaloneValues);
            } catch (IOException e) {
                throw new CacheException("Unable to initialize Clorine cache directory", e);
            }
            FileStore.EvictionListener evictionListener = (file, embeddedKey) -> {
                String evictedKey = embeddedKey != null ? embeddedKey : findKeyForEvictedFile(file);
                if (evictedKey != null) {
                    markDiskEvicted(evictedKey);
                }
            };
            this.diskCoordinator = new DiskCoordinator(fileStore, maxDiskBytes, config.maxPendingOperations(), evictionListener);
        } else {
            this.fileStore = null;
            this.diskCoordinator = null;
            this.standaloneFile = null;
        }
    }

    @Override
    public void put(String key, Object value) {
        byte[] keyBytes;
        if (diskPersistenceEnabled) {
            keyBytes = Utf8Codec.encodeCacheKey(key);
        } else {
            Utf8Codec.validateCacheKey(key);
            keyBytes = null;
        }
        if (value == null) {
            throw new CacheException("Cache value must not be null");
        }
        if (StandaloneCodec.isStandaloneValue(value)) {
            putStandalone(key, keyBytes, value);
            return;
        }
        final Class<?> modelClass = value.getClass();
        ModelFactory.ModelMetadata modelMetadata = ModelFactory.metadata(modelClass);

        if (!diskPersistenceEnabled) {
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
                rejectStandaloneKeyConflict(key);
                if (payloadLength > memory.maxBytes()) {
                    throw new CacheException("Entry exceeds available memory cache capacity");
                }
                putMemoryLocked(key, value, payloadLength);
            }
            return;
        }

        final PayloadCodec.EncodedPayload payload;
        try {
            payload = PayloadCodec.encodeOwned(value, modelMetadata);
        } catch (CacheException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new CacheException("Model serialization failed", e);
        }

        boolean payloadTransferred = false;
        try {
            final int payloadLength = payload.length;
            if (payloadLength > PayloadCodec.MAX_PAYLOAD_SIZE) {
                throw new CacheException("Serialized payload exceeds the maximum size");
            }

            final long completeFileSize = FileStore.completeFileSize(keyBytes, payloadLength);
            final boolean fitsDisk = completeFileSize <= maxDiskBytes;

            synchronized (lock) {
                ensureOpen();
                rejectStandaloneKeyConflict(key);
                final boolean fitsMemory = payloadLength <= memory.maxBytes();
                if (!fitsMemory && !fitsDisk) {
                    throw new CacheException("Entry exceeds both memory and disk cache capacities");
                }
                KeyState state = stateForKey(key);
                if (state.modelClass != null && state.modelClass != modelClass) {
                    String associatedClassName = state.modelClass.getName();
                    cleanupStateIfUnused(key, state);
                    throw new CacheException("Cache key is already associated with model class " + associatedClassName);
                }

                // Queue acceptance happens before any visible state change. A full queue therefore
                // leaves the previous memory and disk value logically untouched.
                final long acceptedVersion = state.version + 1L;
                if (state.entryFile == null) {
                    state.entryFile = fileStore.fileForKey(keyBytes);
                }
                final File entryFile = state.entryFile;
                try {
                    if (fitsDisk) {
                        diskCoordinator.enqueueWrite(state.diskState, entryFile, keyBytes, payload, new DiskCoordinator.Completion() {
                            @Override
                            public void onComplete(DiskCoordinator.MutationResult result) {
                                synchronized (lock) {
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
                                }
                            }
                        });
                        // From this point the worker releases the payload on every task outcome.
                        payloadTransferred = true;
                    } else {
                        enqueueDeleteMutationLocked("remove disk-only predecessor", key, state, entryFile, acceptedVersion);
                    }
                } catch (CacheException e) {
                    cleanupStateIfUnused(key, state);
                    throw e;
                }

                state.version = acceptedVersion;
                state.modelClass = modelClass;
                state.lastReadRefreshMillis = 0L;
                state.diskVisible = false;
                state.diskWritePending = fitsDisk;
                // A memory-only replacement must hide any older on-disk file until its queued
                // delete succeeds. Otherwise an L1 eviction could expose the stale file again.
                state.tombstone = !fitsDisk;
                if (!fitsDisk) {
                    state.diskSize = -1L;
                }
                if (fitsMemory) {
                    putMemoryLocked(key, value, payloadLength);
                } else {
                    removeMemoryLocked(key);
                }
            }
        } finally {
            if (!payloadTransferred) {
                payload.release();
            }
        }
    }

    /**
     * Stores a supported scalar or user map in the global standalone namespace. Queue acceptance
     * precedes publication, while the serialized snapshot is written by the ordered disk worker.
     */
    private void putStandalone(String key, byte[] keyBytes, Object value) {
        Object copiedValue = StandaloneCodec.copyValue(value);
        synchronized (lock) {
            ensureOpen();
            if (!standaloneValues.containsKey(key)) {
                rejectPojoKeyConflict(key, keyBytes);
            }

            Map<String, Object> replacement = new HashMap<String, Object>(standaloneValues);
            replacement.put(key, copiedValue);
            byte[] payload = StandaloneCodec.encodeMap(replacement);
            if (payload.length > maxMemoryBytes) {
                throw new CacheException("Standalone data exceeds memory cache capacity");
            }
            if (diskPersistenceEnabled
                    && StandaloneFile.completeFileSize(payload.length) > maxDiskBytes) {
                throw new CacheException("Standalone data exceeds disk cache capacity");
            }

            if (diskPersistenceEnabled) {
                final long acceptedSnapshotVersion = standaloneSnapshotVersion + 1L;
                diskCoordinator.enqueueStandaloneWrite(standaloneFile, payload, new Runnable() {
                    @Override
                    public void run() {
                        standaloneSnapshotPersisted(acceptedSnapshotVersion);
                    }
                });
                standaloneSnapshotVersion = acceptedSnapshotVersion;
            }
            standaloneMemoryBytes = payload.length;
            updateMemoryCapacityLocked(maxMemoryBytes - standaloneMemoryBytes);
            standaloneValues = replacement;
        }
    }

    /** Must be called while holding {@link #lock}. */
    private void rejectStandaloneKeyConflict(String key) {
        if (hasStandaloneKeyOrTransition(key)) {
            throw new CacheException("Cache key already contains standalone data or has a pending removal; wait for flushAsync() before reusing this key as a POJO");
        }
    }

    /** Must be called while holding {@link #lock}. */
    private void rejectPojoKeyConflict(String key, byte[] keyBytes) {
        MemoryTier.Entry memoryEntry = memory.get(key);
        if (memoryEntry != null && memoryEntry.isValid()) {
            throw new CacheException("Cache key already contains a POJO; remove it before storing standalone data");
        }
        KeyState state = keyStates.get(key);
        if (state != null && (state.modelClass != null || state.diskVisible
                || state.diskWritePending || state.tombstone)) {
            throw new CacheException("Cache key already contains or is replacing a POJO; remove it before storing standalone data");
        }
        if (diskPersistenceEnabled) {
            File entryFile = fileStore.fileForKey(keyBytes);
            if (fileStore.entryExists(entryFile)) {
                throw new CacheException("Cache key already contains a POJO; remove it before storing standalone data");
            }
        }
    }

    @Override
    public <T> T get(String key, Class<T> type) {
        checkBasicLookupArguments(key, type);
        T cachedValue = getMemoryFast(key, type);
        if (cachedValue != null) {
            return cachedValue;
        }
        if (StandaloneCodec.isStandaloneType(type)
                && (type != Object.class || hasStandaloneKeyOrTransition(key))) {
            return getStandalone(key, type);
        }
        if (hasStandaloneKeyOrTransition(key)) {
            throw new CacheException("Cache key is associated with standalone data, not " + type.getName());
        }
        if (!diskPersistenceEnabled) {
            return getMemoryOnlyAfterFastMiss(key, type);
        }

        KeyState directState = null;
        File directEntryFile = null;
        Future<T> queuedRead = null;
        long observedVersion = 0L;
        long observedClearVersion = 0L;
        synchronized (lock) {
            ensureOpen();
            if (hasStandaloneKeyOrTransition(key)) {
                throw new CacheException("Cache key is associated with standalone data, not " + type.getName());
            }
            MemoryTier.Entry memoryEntry = memory.get(key);
            if (memoryEntry != null && memoryEntry.isValid()) {
                if (memoryEntry.value.getClass() != type) {
                    // Preserve eager model-type validation for a live-key type mismatch.
                    ModelFactory.validate(type);
                    throw new CacheException("Cache key is associated with model class " + memoryEntry.value.getClass().getName());
                }
                // Values enter L1 only after key and model validation. An exact runtime-class
                // match therefore proves both invariants without scanning the key or ClassValue.
                return type.cast(memoryEntry.value);
            }

            // L1 misses still receive full validation before any L2/state lookup. Keep this
            // inside the existing critical section so the disk path does not add a lock cycle.
            Utf8Codec.validateCacheKey(key);
            ModelFactory.validate(type);

            KeyState existingState = keyStates.get(key);
            if (existingState != null && existingState.modelClass != null && existingState.modelClass != type) {
                throw new CacheException("Cache key is associated with model class " + existingState.modelClass.getName());
            }

            KeyState state = existingState;
            if (state == null) {
                state = new KeyState();
                state.diskVisible = clearVersion == 0L;
                keyStates.put(key, state);
            }
            if (state.tombstone || (!state.diskVisible && !state.diskWritePending)) {
                cleanupStateIfUnused(key, state);
                return null;
            }

            // A direct read is safe only when all earlier accepted mutations have drained.
            // The read-lock attempt is deliberately non-blocking while holding the state lock.
            if (diskCoordinator.hasNoPendingMutations() && !state.diskWritePending) {
                // Capture the path while the key state is protected. This is also
                // necessary for entries discovered after reopening a persistent cache.
                if (state.entryFile == null) {
                    state.entryFile = fileStore.fileForKey(key);
                }
                if (diskCoordinator.tryAcquireReadLock()) {
                    directState = state;
                    observedVersion = state.version;
                    observedClearVersion = clearVersion;
                    state.inFlightReads++;
                    directEntryFile = state.entryFile;
                }
            }
            if (directState == null) {
                // Keep the fallback lookup under this lock instead of releasing and
                // immediately reacquiring it in getAsyncValidated().
                queuedRead = enqueueDiskReadLocked(key, type, state);
            }
        }

        if (directState != null) {
            try {
                return loadFromDisk(key, type, directState, observedVersion, observedClearVersion, directEntryFile, false, true, null);
            } catch (CacheException e) {
                throw e;
            } catch (Throwable failure) {
                throw new CacheException("Cache lookup failed", failure);
            } finally {
                diskCoordinator.releaseReadLock();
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
        if (StandaloneCodec.isStandaloneType(type)
                && (type != Object.class || hasStandaloneKeyOrTransition(key))) {
            return completedFuture(getStandalone(key, type));
        }
        if (hasStandaloneKeyOrTransition(key)) {
            throw new CacheException("Cache key is associated with standalone data, not " + type.getName());
        }
        if (!diskPersistenceEnabled) {
            return completedFuture(getMemoryOnlyAfterFastMiss(key, type));
        }
        return getAsyncValidated(key, type);
    }

    private boolean hasStandaloneKeyOrTransition(String key) {
        return standaloneValues.containsKey(key) || pendingStandaloneTransitionKeys.contains(key);
    }

    /** Completion callback from the ordered disk worker. */
    private void standaloneSnapshotPersisted(long snapshotVersion) {
        synchronized (lock) {
            clearStandaloneTransitionsThroughLocked(snapshotVersion);
        }
    }

    /** Must be called while holding {@link #lock}. */
    private void clearStandaloneTransitionsThroughLocked(long snapshotVersion) {
        Iterator<Map.Entry<String, Long>> iterator = pendingStandaloneTransitions.entrySet().iterator();
        boolean changed = false;
        while (iterator.hasNext()) {
            if (iterator.next().getValue() <= snapshotVersion) {
                iterator.remove();
                changed = true;
            }
        }
        if (changed) {
            pendingStandaloneTransitionKeys = Collections.unmodifiableSet(
                    new HashSet<String>(pendingStandaloneTransitions.keySet()));
        }
    }

    @SuppressWarnings("unchecked")
    private <T> T getStandalone(String key, Class<T> type) {
        Utf8Codec.validateCacheKey(key);
        synchronized (lock) {
            ensureOpen();
            if (!standaloneValues.containsKey(key)) {
                if (pendingStandaloneTransitions.containsKey(key)) {
                    return null;
                }
                MemoryTier.Entry memoryEntry = memory.get(key);
                KeyState state = keyStates.get(key);
                boolean hasPojo = memoryEntry != null && memoryEntry.isValid()
                        || state != null && state.modelClass != null
                        || diskPersistenceEnabled && fileStore.entryExists(fileStore.fileForKey(key));
                if (hasPojo) {
                    throw new CacheException("Cache key is associated with a POJO, not standalone type "
                            + type.getName());
                }
                return null;
            }

            Object value = standaloneValues.get(key);
            Class<?> expectedType = StandaloneCodec.boxed(type);
            if (type != Object.class && !expectedType.isInstance(value)) {
                throw new CacheException("Cache key is associated with standalone type "
                        + value.getClass().getName() + ", not " + type.getName());
            }
            return (T) StandaloneCodec.copyValue(value);
        }
    }

    private <T> T getMemoryOnlyAfterFastMiss(String key, Class<T> type) {
        synchronized (lock) {
            ensureOpen();
            if (hasStandaloneKeyOrTransition(key)) {
                throw new CacheException("Cache key is associated with standalone data, not " + type.getName());
            }
            MemoryTier.Entry entry = memory.get(key);
            if (entry == null || !entry.isValid()) {
                Utf8Codec.validateCacheKey(key);
                ModelFactory.validate(type);
                return null;
            }
            if (entry.value.getClass() != type) {
                ModelFactory.validate(type);
                throw new CacheException("Cache key is associated with model class " + entry.value.getClass().getName());
            }
            return type.cast(entry.value);
        }
    }

    /**
     * Lock-free L1 read path. The final identity check gives a linearization point against
     * concurrent replacement, removal, and clear without taking CacheImpl.lock.
     */
    private <T> T getMemoryFast(String key, Class<T> type) {
        for (; ; ) {
            ensureOpen();
            MemoryTier.Entry entry = memory.get(key);
            if (entry == null) {
                return null;
            }
            if (!entry.isValid()) {
                continue;
            }
            if (entry.value.getClass() != type) {
                ModelFactory.validate(type);
                if (!entry.isValid()) {
                    continue;
                }
                throw new CacheException("Cache key is associated with model class " + entry.value.getClass().getName());
            }
            T value = type.cast(entry.value);
            if (entry.isValid()) {
                return value;
            }
        }
    }

    private <T> Future<T> getAsyncValidated(final String key, final Class<T> type) {
        synchronized (lock) {
            ensureOpen();
            if (hasStandaloneKeyOrTransition(key)) {
                throw new CacheException("Cache key is associated with standalone data, not " + type.getName());
            }
            MemoryTier.Entry memoryEntry = memory.get(key);
            if (memoryEntry != null && memoryEntry.isValid()) {
                if (memoryEntry.value.getClass() != type) {
                    ModelFactory.validate(type);
                    throw new CacheException("Cache key is associated with model class " + memoryEntry.value.getClass().getName());
                }
                return new ImmediateFuture<T>(type.cast(memoryEntry.value));
            }

            Utf8Codec.validateCacheKey(key);
            ModelFactory.validate(type);

            KeyState existingState = keyStates.get(key);
            if (existingState != null && existingState.modelClass != null && existingState.modelClass != type) {
                throw new CacheException("Cache key is associated with model class " + existingState.modelClass.getName());
            }

            KeyState state = existingState;
            if (state == null) {
                state = new KeyState();
                state.diskVisible = clearVersion == 0L;
                keyStates.put(key, state);
            }
            return enqueueDiskReadLocked(key, type, state);
        }
    }

    /**
     * Must be called while holding {@code lock}.
     */
    private <T> Future<T> enqueueDiskReadLocked(final String key, final Class<T> type, final KeyState state) {
        diskCoordinator.clearPendingWrite(state.diskState);
        if (state.tombstone || (!state.diskVisible && !state.diskWritePending)) {
            cleanupStateIfUnused(key, state);
            return completedFuture(null);
        }
        final long observedVersion = state.version;
        final long observedClearVersion = clearVersion;
        state.inFlightReads++;
        DiskReadContext<T> context = new DiskReadContext<T>(key, type, state, observedVersion, observedClearVersion);
        DiskReadTask<T> task = new DiskReadTask<T>(context);
        try {
            diskCoordinator.executeRead(task);
        } catch (RejectedExecutionException e) {
            task.cancel(false); // done() releases the in-flight read state.
            throw new CacheException("Clorine disk queue is full; lookup was not accepted", e);
        }
        return task;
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
        diskCoordinator.acquireReadLockInterruptibly();
        try {
            return loadFromDisk(key, type, state, observedVersion, observedClearVersion, null, true, context != null, context);
        } finally {
            diskCoordinator.releaseReadLock();
        }
    }

    /**
     * Must be called while holding {@code lock}.
     */
    private void releaseDiskReadLocked(String key, KeyState state) {
        if (state.inFlightReads > 0) {
            state.inFlightReads--;
        }
        cleanupStateIfUnused(key, state);
    }

    @Override
    public void remove(final String key) {
        Utf8Codec.validateCacheKey(key);
        synchronized (lock) {
            ensureOpen();
            if (removeStandaloneLocked(key)) {
                return;
            }
            if (!diskPersistenceEnabled) {
                removeMemoryLocked(key);
                return;
            }
            final KeyState state = stateForKey(key);
            if (!state.diskVisible && !state.diskWritePending && !state.tombstone && state.diskSize == 0L) {
                removeMemoryLocked(key);
                state.modelClass = null;
                state.lastReadRefreshMillis = 0L;
                state.diskSize = 0L;
                cleanupStateIfUnused(key, state);
                return;
            }
            if (state.entryFile == null) {
                state.entryFile = fileStore.fileForKey(key);
            }
            final File entryFile = state.entryFile;
            final long acceptedVersion = state.version + 1L;
            try {
                enqueueDeleteMutationLocked("remove cache entry", key, state, entryFile, acceptedVersion);
            } catch (CacheException e) {
                cleanupStateIfUnused(key, state);
                throw e;
            }

            diskCoordinator.clearPendingWrite(state.diskState);
            removeMemoryLocked(key);
            state.version = acceptedVersion;
            state.modelClass = null;
            state.lastReadRefreshMillis = 0L;
            state.diskVisible = false;
            state.diskWritePending = false;
            state.tombstone = true;
            state.diskSize = -1L;
        }
    }

    /** Must be called while holding {@link #lock}. */
    private boolean removeStandaloneLocked(String key) {
        if (!standaloneValues.containsKey(key)) {
            return false;
        }
        Map<String, Object> replacement = new HashMap<String, Object>(standaloneValues);
        replacement.remove(key);
        byte[] replacementPayload = replacement.isEmpty() ? null : StandaloneCodec.encodeMap(replacement);
        if (diskPersistenceEnabled) {
            final long acceptedSnapshotVersion = standaloneSnapshotVersion + 1L;
            Runnable onSuccess = new Runnable() {
                @Override
                public void run() {
                    standaloneSnapshotPersisted(acceptedSnapshotVersion);
                }
            };
            if (replacement.isEmpty()) {
                diskCoordinator.enqueueStandaloneClear(standaloneFile, onSuccess);
            } else {
                diskCoordinator.enqueueStandaloneWrite(standaloneFile, replacementPayload, onSuccess);
            }
            standaloneSnapshotVersion = acceptedSnapshotVersion;
            pendingStandaloneTransitions.put(key, acceptedSnapshotVersion);
            pendingStandaloneTransitionKeys = Collections.unmodifiableSet(
                    new HashSet<String>(pendingStandaloneTransitions.keySet()));
        }
        standaloneMemoryBytes = replacementPayload == null ? 0L : replacementPayload.length;
        updateMemoryCapacityLocked(maxMemoryBytes - standaloneMemoryBytes);
        standaloneValues = replacement;
        return true;
    }

    @Override
    public void clear() {
        synchronized (lock) {
            ensureOpen();
            if (!diskPersistenceEnabled) {
                standaloneValues = new HashMap<String, Object>();
                standaloneMemoryBytes = 0L;
                memory.setMaxBytes(maxMemoryBytes);
                memory.clear();
                return;
            }
            final long acceptedSnapshotVersion = standaloneSnapshotVersion + 1L;
            for (String key : standaloneValues.keySet()) {
                pendingStandaloneTransitions.put(key, acceptedSnapshotVersion);
            }
            pendingStandaloneTransitionKeys = Collections.unmodifiableSet(
                    new HashSet<String>(pendingStandaloneTransitions.keySet()));
            diskCoordinator.enqueueClear(standaloneFile, new DiskCoordinator.Completion() {
                @Override
                public void onComplete(DiskCoordinator.MutationResult result) {
                    synchronized (lock) {
                        if (result.succeeded()) {
                            clearStandaloneTransitionsThroughLocked(acceptedSnapshotVersion);
                        }
                        long knownSize = result.succeeded() ? 0L : -1L;
                        for (KeyState state : keyStates.values()) {
                            diskCoordinator.setWorkerDiskSize(state.diskState, knownSize);
                        }
                    }
                }
            });

            standaloneSnapshotVersion = acceptedSnapshotVersion;
            standaloneValues = new HashMap<String, Object>();
            standaloneMemoryBytes = 0L;
            memory.setMaxBytes(maxMemoryBytes);
            memory.clear();
            clearVersion++;
            Iterator<Map.Entry<String, KeyState>> iterator = keyStates.entrySet().iterator();
            while (iterator.hasNext()) {
                KeyState state = iterator.next().getValue();
                state.version++;
                state.modelClass = null;
                state.lastReadRefreshMillis = 0L;
                state.diskVisible = false;
                state.diskWritePending = false;
                diskCoordinator.clearPendingWrite(state.diskState);
                state.tombstone = false;
                // Clear is asynchronous and may fail partway through; keep the size unknown
                // until a later operation confirms deletion or replaces the entry.
                state.diskSize = -1L;
                if (state.inFlightReads == 0) {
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
            return diskCoordinator.flushAsync();
        }
    }

    @Override
    public void close() {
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
        synchronized (state) {
            long currentRefresh = state.lastReadRefreshMillis;
            if (currentRefresh > 0L && System.currentTimeMillis() - currentRefresh < FileStore.DISK_READ_REFRESH_MILLIS) {
                return;
            }
            final long previousRefreshMillis;
            synchronized (lock) {
                if (keyStates.get(key) != state || state.version != observedVersion || clearVersion != observedClearVersion) {
                    return;
                }
                previousRefreshMillis = state.lastReadRefreshMillis;
            }

            long refreshedMillis = fileStore.refreshReadTime(entryFile, previousRefreshMillis);
            if (refreshedMillis != previousRefreshMillis) {
                synchronized (lock) {
                    if (keyStates.get(key) == state && state.version == observedVersion && clearVersion == observedClearVersion) {
                        state.lastReadRefreshMillis = refreshedMillis;
                    }
                }
            }
        }
    }

    private <T> T loadFromDisk(String key, Class<T> type, KeyState state, long observedVersion, long observedClearVersion, File directEntryFile, boolean checkTombstoneOnEntry, boolean releaseInFlightRead, DiskReadContext<?> readContext) {
        releaseInFlightRead = releaseInFlightRead || readContext != null;
        boolean inFlightReadReleased = false;
        try {
            final File entryFile;
            if (directEntryFile != null) {
                // The synchronous caller resolved this stable path while holding lock and
                // has held the coordinator read lock since then, so no mutation can replace it.
                entryFile = directEntryFile;
            } else {
                synchronized (lock) {
                    if (checkTombstoneOnEntry && (state.tombstone || (!state.diskVisible && !state.diskWritePending))) {
                        return null;
                    }
                    // Queued reads resolve the path only after acquiring the coordinator read lock.
                    if (state.entryFile == null) {
                        state.entryFile = fileStore.fileForKey(key);
                    }
                    entryFile = state.entryFile;
                }
            }

            final EntryFileIO.PayloadBuffer payload;
            try {
                payload = fileStore.readPayloadBuffer(entryFile, key);
            } catch (IOException e) {
                throw new CacheException("Unable to read cache entry for key", e);
            }
            if (payload == null) {
                markDiskUnavailable(key, state, observedVersion, observedClearVersion, releaseInFlightRead, readContext);
                inFlightReadReleased = releaseInFlightRead;
                return null;
            }

            // Share one metadata resolution between construction and field decoding.
            ModelFactory.ModelMetadata modelMetadata = ModelFactory.metadata(type);
            T model = ModelFactory.instantiate(type, modelMetadata);
            try {
                PayloadCodec.decodeInto(payload.data, payload.offset, payload.length, model, modelMetadata);
            } catch (PayloadCodec.PayloadFormatException e) {
                fileStore.discardInvalid(entryFile);
                markDiskUnavailable(key, state, observedVersion, observedClearVersion, releaseInFlightRead, readContext);
                inFlightReadReleased = releaseInFlightRead;
                return null;
            }

            // The volatile timestamp makes the common case lock-free. The per-key monitor
            // coordinates only the occasional filesystem timestamp refresh, not every hit.
            refreshReadTimeIfCurrent(key, state, entryFile, observedVersion, observedClearVersion);

            synchronized (lock) {
                KeyState current = keyStates.get(key);
                boolean unchanged = current == state && state.version == observedVersion && clearVersion == observedClearVersion;
                if (current == state && state.modelClass != null && state.modelClass != type) {
                    throw new CacheException("Cache key is associated with model class " + state.modelClass.getName());
                }
                if (unchanged) {
                    state.modelClass = type;
                    if (payload.length <= memory.maxBytes()) {
                        putMemoryLocked(key, model, payload.length);
                    }
                }
                if (releaseInFlightRead) {
                    // Fold read completion into the promotion lock for both sync and async L2.
                    releaseDiskReadLocked(key, state, readContext);
                    inFlightReadReleased = true;
                }
            }
            return model;
        } finally {
            // Error/exception exits still release the in-flight reader exactly once.
            if (releaseInFlightRead && !inFlightReadReleased) {
                synchronized (lock) {
                    releaseDiskReadLocked(key, state, readContext);
                }
            }
        }
    }

    /**
     * Performs constant-time lookup argument checks before the L1 fast path.
     */
    private static void checkBasicLookupArguments(String key, Class<?> type) {
        if (key == null) {
            throw new CacheException("Cache key must not be null");
        }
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
        if (type == null) {
            throw new CacheException("Model type must not be null");
        }
    }

    private KeyState stateForKey(String key) {
        KeyState state = keyStates.get(key);
        if (state == null) {
            state = new KeyState();
            state.diskVisible = clearVersion == 0L;
            keyStates.put(key, state);
        }
        return state;
    }

    private void cleanupStateIfUnused(String key, KeyState state) {
        if (state.inFlightReads != 0 || state.diskWritePending || state.tombstone || (state.diskVisible && state.modelClass != null) || memory.containsKey(key)) {
            return;
        }
        state.modelClass = null;
        if (keyStates.get(key) == state) {
            keyStates.remove(key);
        }
    }

    private void markDiskUnavailable(String key, KeyState state, long observedVersion, long observedClearVersion, boolean releaseInFlightRead, DiskReadContext<?> readContext) {
        synchronized (lock) {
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
        synchronized (lock) {
            KeyState state = keyStates.get(key);
            if (state != null) {
                // A write accepted after the eviction-producing write may still be queued.
                // Keep its pending flag and type association until that write completes.
                state.diskVisible = false;
                state.lastReadRefreshMillis = 0L;
                state.tombstone = false;
                state.diskSize = 0L;
                diskCoordinator.setWorkerDiskSize(state.diskState, 0L);
                cleanupStateIfUnused(key, state);
            }
        }
    }

    private String findKeyForEvictedFile(File evictedFile) {
        synchronized (lock) {
            // Most live cache entries already retain their hashed path; compare those first
            // and avoid recomputing SHA-256 while holding the global cache lock.
            for (Map.Entry<String, KeyState> entry : keyStates.entrySet()) {
                File knownFile = entry.getValue().entryFile;
                if (knownFile != null && knownFile.equals(evictedFile)) {
                    return entry.getKey();
                }
            }
            // A state can predate path resolution (for example, an L2 miss after reopen).
            for (Map.Entry<String, KeyState> entry : keyStates.entrySet()) {
                if (entry.getValue().entryFile == null && fileStore.fileForKey(entry.getKey()).equals(evictedFile)) {
                    return entry.getKey();
                }
            }
        }
        return null;
    }


    /**
     * Must be called while holding {@code lock}.
     */
    private void updateMemoryCapacityLocked(long capacityBytes) {
        List<String> evictedKeys = memory.setMaxBytes(capacityBytes);
        for (String evictedKey : evictedKeys) {
            KeyState evictedState = keyStates.get(evictedKey);
            if (evictedState != null) {
                cleanupStateIfUnused(evictedKey, evictedState);
            }
        }
    }

    /**
     * Must be called while holding {@code lock}.
     */
    private void putMemoryLocked(String key, Object value, long weight) {
        List<String> evictedKeys = memory.putValue(key, value, weight);
        for (String evictedKey : evictedKeys) {
            KeyState evictedState = keyStates.get(evictedKey);
            if (evictedState != null) {
                cleanupStateIfUnused(evictedKey, evictedState);
            }
        }
    }

    /**
     * Must be called while holding {@code lock}.
     */
    private void removeMemoryLocked(String key) {
        memory.removeEntry(key);
    }

    private static <T> Future<T> completedFuture(T value) {
        return new ImmediateFuture<T>(value);
    }

    /**
     * Must be called while holding {@code lock}; queue acceptance precedes visible state changes.
     */
    private void enqueueDeleteMutationLocked(final String operation, final String key, final KeyState state, final File entryFile, final long acceptedVersion) {
        diskCoordinator.enqueueDelete(operation, entryFile, state.diskState, result -> {
            synchronized (lock) {
                if (result.succeeded() && keyStates.get(key) == state && state.version == acceptedVersion) {
                    state.diskVisible = false;
                    state.diskWritePending = false;
                    state.tombstone = false;
                    state.diskSize = 0L;
                    cleanupStateIfUnused(key, state);
                }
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

        DiskReadContext(String key, Class<T> type, KeyState state, long observedVersion, long observedClearVersion) {
            this.key = key;
            this.type = type;
            this.state = state;
            this.observedVersion = observedVersion;
            this.observedClearVersion = observedClearVersion;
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
                    releaseLocked();
                }
            }
        }

        private void releaseLocked() {
            if (!released) {
                released = true;
                releaseDiskReadLocked(key, state);
            }
        }
    }

    /**
     * One FutureTask plus its callable context owns async disk-read lifecycle.
     */
    private final class DiskReadTask<T> extends FutureTask<T> {
        private final DiskReadContext<T> context;

        DiskReadTask(DiskReadContext<T> context) {
            super(context);
            this.context = context;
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
        private long version;
        private int inFlightReads;
        private File entryFile;
        /**
         * Exact known on-disk size, or -1 when an earlier mutation/reopen makes it unknown.
         */
        private long diskSize = -1L;
        /**
         * Worker-owned physical disk metadata, separate from cache-visible consistency state.
         */
        private final DiskCoordinator.EntryState diskState = new DiskCoordinator.EntryState();
        private volatile long lastReadRefreshMillis;
        private Class<?> modelClass;
        private boolean diskVisible;
        private boolean diskWritePending;
        private boolean tombstone;
    }
}

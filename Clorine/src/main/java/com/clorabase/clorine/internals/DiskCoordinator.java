package com.clorabase.clorine.internals;

import com.clorabase.clorine.CacheException;
import com.clorabase.clorine.codecs.PayloadCodec;
import com.clorabase.clorine.codecs.StandaloneCodec;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Coordinates ordered POJO-entry and standalone persistence workers, mutation completion,
 * write coalescing, shared disk-capacity accounting, and striped entry I/O visibility.
 * Cache-visible key versions and visibility remain owned by ClorineCache.
 */
public final class DiskCoordinator {
    private static final int ENTRY_IO_LOCK_STRIPES = 64;

    public interface Completion {
        void onComplete(MutationResult result);
    }

    /**
     * Per-key disk-worker metadata; distinct from ClorineCache's cache-consistency state.
     */
    public static final class EntryState {
        private static final AtomicIntegerFieldUpdater<EntryState> IN_FLIGHT_READS =
                AtomicIntegerFieldUpdater.newUpdater(EntryState.class, "inFlightReads");

        public volatile long workerDiskSize = 0L;
        /** Atomic cache-visible reader count used by direct reads and tracked delete tasks. */
        public volatile int inFlightReads;
        private WriteHandle pendingWrite;

        public EntryState() {
        }

        public void incrementInFlightReads() {
            IN_FLIGHT_READS.incrementAndGet(this);
        }

        public int decrementInFlightReads() {
            int remaining = IN_FLIGHT_READS.decrementAndGet(this);
            if (remaining < 0) {
                IN_FLIGHT_READS.incrementAndGet(this);
                throw new IllegalStateException("Disk read count became negative");
            }
            return remaining;
        }
    }

    /**
     * Opaque identity for an accepted write, used only for same-epoch coalescing.
     */
    public static class WriteHandle {
        private final long flushSequence;
        private volatile boolean superseded;

        public WriteHandle(long flushSequence) {
            this.flushSequence = flushSequence;
        }

        public final boolean isSuperseded() {
            return superseded;
        }

        private void supersede() {
            superseded = true;
        }
    }

    /**
     * Immutable mutation result returned to ClorineCache. Successful writes publish their
     * completion while holding the target mutation lock so later capacity eviction cannot
     * overtake the corresponding cache-state update.
     */
    public record MutationResult(WriteHandle writeHandle, boolean succeeded,
                                 boolean targetMayRemain, long diskSize, Exception failure) {
    }

    private final FileStore fileStore;
    private final long maxDiskBytes;
    private final FileStore.EvictionListener evictionListener;
    /** Serial, key-striped POJO workers; every operation for one key targets the same stripe. */
    private final DiskWorker[] diskWorkers;
    /** Serializes standalone namespace persistence independently from POJO entry work. */
    private final ThreadPoolExecutor standaloneExecutor;
    /** Shared logical-operation bound across both worker queues. */
    private final Semaphore pendingOperationPermits;
    /**
     * Global barrier used for cache-wide clear, capacity-driven eviction, and conservative
     * deletes that cannot prove the target has no in-flight readers. Direct readers honor
     * waitingWriters explicitly; the non-fair lock avoids fair-queue checks on the hot read path.
     */
    private final ReentrantReadWriteLock diskIoLock = new ReentrantReadWriteLock(false);
    /** Exclusive per-path mutation locks; normal reads rely on atomic replacement instead. */
    private final ReentrantLock[] entryMutationLocks = new ReentrantLock[ENTRY_IO_LOCK_STRIPES];
    /** Counts global clear/eviction writers so new direct readers do not barge ahead. */
    private final AtomicInteger waitingWriters = new AtomicInteger();
    /** Coordinates same-flush-epoch standalone snapshot coalescing. */
    private final Object standaloneTaskLock = new Object();
    private StandaloneWriteTask pendingStandaloneWrite;
    /** Number of accepted standalone mutations, guarded by {@code standaloneTaskLock}. */
    private long standaloneSubmittedMutations;
    /** Highest submitted standalone mutation sequence drained by an accepted flush barrier. */
    private volatile long standaloneFlushedMutations;
    /** Accessed only by the dedicated standalone worker and its queued flush barriers. */
    private final List<Throwable> standaloneFailures = new ArrayList<>();
    /**
     * Read and changed by ClorineCache only while holding its state lock.
     */
    private long flushSequence;

    public DiskCoordinator(FileStore fileStore, long maxDiskBytes, int maxPendingOperations, final FileStore.EvictionListener evictionListener) {
        if (fileStore == null) {
            throw new IllegalArgumentException("fileStore must not be null");
        }
        if (evictionListener == null) {
            throw new IllegalArgumentException("evictionListener must not be null");
        }
        this.fileStore = fileStore;
        this.maxDiskBytes = maxDiskBytes;
        this.evictionListener = evictionListener;
        this.pendingOperationPermits = new Semaphore(maxPendingOperations);
        for (int i = 0; i < entryMutationLocks.length; i++) {
            entryMutationLocks[i] = new ReentrantLock(false);
        }
        int workerCount = diskWorkerCount();
        this.diskWorkers = new DiskWorker[workerCount];
        for (int i = 0; i < workerCount; i++) {
            this.diskWorkers[i] = new DiskWorker(i, maxPendingOperations);
        }
        this.standaloneExecutor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(maxPendingOperations), runnable -> {
                    Thread thread = new Thread(runnable, "clorine-standalone-worker");
                    thread.setDaemon(true);
                    return thread;
                }, new ThreadPoolExecutor.AbortPolicy());
    }

    /**
     * Queues an unkeyed internal task on stripe zero. Retained for package-level maintenance
     * and tests; cache reads should use the keyed overload to preserve per-key ordering.
     */
    public void executeRead(Runnable task) throws RejectedExecutionException {
        executeReadOnWorker(diskWorkers[0], task);
    }

    /**
     * Queued reads use the same serial worker stripe as writes and deletes for their key. This
     * preserves key-local FIFO while allowing unrelated keys to progress independently.
     */
    public void executeRead(String key, Runnable task) throws RejectedExecutionException {
        executeReadOnWorker(workerForKey(key), task);
    }

    private void executeReadOnWorker(DiskWorker worker, Runnable task) {
        executeQueuedSingle(worker.executor, task);
        markWorkerUsed(worker);
    }

    public boolean tryAcquireReadLock() {
        // Readers that passed this check before a writer announced itself are already in
        // flight; new attempts stop while either worker has a writer queued for the lock.
        return waitingWriters.get() == 0 && tryLockImmediately(diskIoLock.readLock());
    }

    /**
     * Attempts a direct read under the global clear/eviction barrier. Ordinary entry replacement
     * is atomic, so successful reads do not need a per-path lock. Destructive operations that
     * cannot safely overlap a read use the global write side; invalid cleanup revalidates under
     * the target path's mutation lock.
     */
    public boolean tryAcquireReadLock(File entryFile) {
        if (entryFile == null) {
            return false;
        }
        return tryAcquireReadLock();
    }

    public void acquireReadLockInterruptibly() throws InterruptedException {
        diskIoLock.readLock().lockInterruptibly();
    }

    /** The file argument is retained for call-site compatibility; normal reads use no path lock. */
    public void acquireReadLockInterruptibly(File entryFile) throws InterruptedException {
        if (entryFile == null) {
            throw new IllegalArgumentException("Entry file must not be null");
        }
        diskIoLock.readLock().lockInterruptibly();
    }

    public void releaseReadLock() {
        diskIoLock.readLock().unlock();
    }

    public void releaseReadLock(File entryFile) {
        diskIoLock.readLock().unlock();
    }

    /** Entry mutations share the global read side and exclusively lock only their path stripe. */
    private void acquireEntryWriteLock(File entryFile) {
        diskIoLock.readLock().lock();
        entryMutationLockForFile(entryFile).lock();
    }

    private void releaseEntryWriteLock(File entryFile) {
        entryMutationLockForFile(entryFile).unlock();
        diskIoLock.readLock().unlock();
    }

    private ReentrantLock entryMutationLockForFile(File entryFile) {
        if (entryFile == null) {
            throw new IllegalArgumentException("Entry file must not be null");
        }
        return entryMutationLocks[entryFile.getName().hashCode() & (entryMutationLocks.length - 1)];
    }

    /**
     * Removes an invalid file only after serializing with replacement/deletion of the same path.
     * The current file is re-read before deletion so a stale reader cannot remove a newer valid
     * replacement. A null expected payload represents an invalid envelope; otherwise only the
     * same malformed payload bytes are eligible for removal.
     */
    public void discardInvalidEntry(File entryFile, String key, EntryFileIO.PayloadBuffer expectedPayload) {
        acquireEntryWriteLock(entryFile);
        try {
            fileStore.discardInvalidIfUnchanged(entryFile, key, expectedPayload);
        } finally {
            releaseEntryWriteLock(entryFile);
        }
    }

    private static boolean tryLockImmediately(java.util.concurrent.locks.Lock lock) {
        try {
            // The timed form is interruptible and bounded; the underlying global lock is non-fair.
            return lock.tryLock(0L, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    public synchronized void awaitActiveReaders() {
        acquireWriteLock();
        diskIoLock.writeLock().unlock();
    }

    /**
     * Announces a writer before it queues on the non-fair lock, preventing new direct readers
     * from repeatedly barging ahead. A counter is required because multiple POJO stripes and the
     * standalone worker can wait for this shared lock concurrently.
     */
    private void acquireWriteLock() {
        waitingWriters.incrementAndGet();
        try {
            diskIoLock.writeLock().lock();
        } finally {
            waitingWriters.decrementAndGet();
        }
    }

    public void setWorkerDiskSize(EntryState state, long size) {
        state.workerDiskSize = size;
    }

    public void clearPendingWrite(EntryState state) {
        state.pendingWrite = null;
    }

    public void clearPendingWriteIfCurrent(EntryState state, WriteHandle handle) {
        if (state.pendingWrite == handle) {
            state.pendingWrite = null;
        }
    }

    public void enqueueWrite(EntryState state, File entryFile, byte[] keyBytes, PayloadCodec.EncodedPayload payload, Completion completion) {
        enqueueWrite(null, state, entryFile, keyBytes, payload, completion);
    }

    public void enqueueWrite(String key, EntryState state, File entryFile, byte[] keyBytes,
                             PayloadCodec.EncodedPayload payload, Completion completion) {
        final long acceptedFlushSequence = flushSequence;
        WriteHandle previous = state.pendingWrite;
        if (previous instanceof WriteTask previousTask
                && previous.flushSequence == acceptedFlushSequence) {
            synchronized (previousTask) {
                if (!previousTask.started && !previousTask.isSuperseded()) {
                    PayloadCodec.EncodedPayload oldPayload = previousTask.payload;
                    previousTask.keyBytes = keyBytes;
                    previousTask.payload = payload;
                    previousTask.completion = completion;
                    // The queued task now owns the newest encoded bytes. Recycle the displaced
                    // encoder buffer immediately instead of retaining it until a dead task runs.
                    oldPayload.release();
                    return;
                }
            }
        }

        DiskWorker worker = workerForKey(key);
        WriteTask task = new WriteTask(worker, state, entryFile, keyBytes, payload,
                acceptedFlushSequence, completion);

        // Queue acceptance must precede superseding a predecessor. If the bounded queue rejects
        // this task, the previously accepted write remains responsible for persisting the key.
        enqueueMutation(worker, "write cache entry", task);

        // Publish the accepted replacement before making the predecessor observably skipped.
        // A worker that sees superseded=true can then safely omit cache completion bookkeeping.
        state.pendingWrite = task;
        if (previous != null && previous.flushSequence == acceptedFlushSequence) {
            previous.supersede();
        }
    }

    public void enqueueDelete(String operation, File entryFile, EntryState state, Completion completion) {
        enqueueDelete(null, operation, entryFile, state, false, completion);
    }

    /** Queues a conservative delete for callers without cache reader tracking. */
    public void enqueueDelete(String key, String operation, File entryFile,
                              EntryState state, Completion completion) {
        enqueueDelete(key, operation, entryFile, state, false, completion);
    }

    /**
     * Queues a delete whose {@link EntryState#inFlightReads} count is maintained by the cache.
     * When tracking is enabled and no target reader is active, an entry-local lock is used only
     * when unrelated readers are currently in flight; otherwise the cheaper global lock is used.
     * Legacy callers retain conservative global-barrier behavior.
     */
    public void enqueueDelete(String key, String operation, File entryFile, EntryState state,
                              boolean readerTrackingEnabled, Completion completion) {
        DiskWorker worker = workerForKey(key);
        DeleteTask task = new DeleteTask(worker, operation, entryFile, state, readerTrackingEnabled, completion);
        enqueueMutation(worker, operation, task);
        // A queued delete separates later writes from any earlier coalescing candidate.
        state.pendingWrite = null;
    }

    public void enqueueClear(Completion completion) {
        enqueueClear(null, completion);
    }

    /**
     * Queues a caller-owned stable standalone namespace snapshot. Serialization is deferred until
     * the task starts so snapshots superseded in the queue never allocate encoded payloads.
     * The lazy overload below is preferred when the caller can provide a pin/release protocol.
     */
    public void enqueueStandaloneWrite(StandaloneFile standaloneFile, Map<String, Object> snapshot,
                                       int expectedPayloadLength,
                                       Consumer<Map<String, StandaloneCodec.EncodedValueRange>> onSuccess) {
        if (standaloneFile == null || snapshot == null || expectedPayloadLength < 4) {
            throw new IllegalArgumentException("Standalone file, snapshot, and payload length must be valid");
        }
        enqueueStandaloneSnapshot(standaloneFile, null, snapshot, null, null,
                expectedPayloadLength, onSuccess);
    }

    /**
     * Queues a lazily pinned namespace snapshot. The supplier is invoked under {@code snapshotLock}
     * only after the task wins the coalescing race and starts serialization. Callers may therefore
     * mutate the live namespace in place while this task remains queued; once pinned, the cache
     * freezes small maps with one copy and uses sparse per-key undo records for larger maps.
     */
    public void enqueueStandaloneWrite(StandaloneFile standaloneFile, Object snapshotLock,
                                       Supplier<Map<String, Object>> snapshotSupplier,
                                       Consumer<Map<String, Object>> snapshotRelease,
                                       int expectedPayloadLength,
                                       Consumer<Map<String, StandaloneCodec.EncodedValueRange>> onSuccess) {
        if (standaloneFile == null || snapshotLock == null || snapshotSupplier == null
                || snapshotRelease == null || expectedPayloadLength < 4) {
            throw new IllegalArgumentException("Standalone snapshot lock, supplier, release, file, and size must be valid");
        }
        enqueueStandaloneSnapshot(standaloneFile, snapshotLock, null, snapshotSupplier,
                snapshotRelease, expectedPayloadLength, onSuccess);
    }

    /** Queues a same-size value patch, preserving its predecessor snapshot in FIFO order. */
    public void enqueueStandalonePatch(StandaloneFile standaloneFile, byte[] encodedValue,
                                       int expectedPayloadLength, int valueOffset,
                                       Consumer<Map<String, StandaloneCodec.EncodedValueRange>> onSuccess) {
        if (standaloneFile == null || encodedValue == null) {
            throw new IllegalArgumentException("Standalone file and encoded value must not be null");
        }
        enqueueStandaloneTask(new StandaloneWriteTask(standaloneFile, encodedValue, null, null, null, null,
                expectedPayloadLength, false, valueOffset, false, flushSequence, onSuccess),
                "patch standalone data");
    }

    /** Queues deletion of the global standalone-value file. */
    public void enqueueStandaloneClear(StandaloneFile standaloneFile,
                                       Consumer<Map<String, StandaloneCodec.EncodedValueRange>> onSuccess) {
        if (standaloneFile == null) {
            throw new IllegalArgumentException("Standalone file must not be null");
        }
        enqueueStandaloneTask(new StandaloneWriteTask(standaloneFile, null, null, null, null, null, 0, true,
                -1, true, flushSequence, onSuccess), "clear standalone data");
    }

    /**
     * Queues a full namespace snapshot, folding it into an equivalent queued snapshot task in
     * place when possible. In-place coalescing keeps the queued task's queue slot and permit and
     * replaces only its snapshot description, so bursts of same-epoch writes do not repeatedly
     * submit and remove tasks on the standalone worker queue.
     */
    private void enqueueStandaloneSnapshot(StandaloneFile standaloneFile, Object snapshotLock,
                                           Map<String, Object> snapshot,
                                           Supplier<Map<String, Object>> snapshotSupplier,
                                           Consumer<Map<String, Object>> snapshotRelease,
                                           int expectedPayloadLength,
                                           Consumer<Map<String, StandaloneCodec.EncodedValueRange>> onSuccess) {
        synchronized (standaloneTaskLock) {
            StandaloneWriteTask previous = pendingStandaloneWrite;
            if (previous != null && previous.canCoalesceInPlace(standaloneFile, snapshotLock, flushSequence)) {
                previous.coalesceInPlace(snapshot, snapshotSupplier, snapshotRelease,
                        expectedPayloadLength, onSuccess);
                // Flush barriers target accepted mutations, not queued tasks: the folded
                // mutation is part of the queued task's snapshot and must still be flushed.
                standaloneSubmittedMutations++;
                return;
            }
            enqueueStandaloneTaskLocked(new StandaloneWriteTask(standaloneFile, null, snapshot,
                    snapshotLock, snapshotSupplier, snapshotRelease, expectedPayloadLength,
                    false, -1, true, flushSequence, onSuccess), "write standalone data");
        }
    }

    private void enqueueStandaloneTask(StandaloneWriteTask task, String operation) {
        synchronized (standaloneTaskLock) {
            enqueueStandaloneTaskLocked(task, operation);
        }
    }

    /** Queues {@code task}; callers must hold {@link #standaloneTaskLock}. */
    private void enqueueStandaloneTaskLocked(StandaloneWriteTask task, String operation) {
        // Queue acceptance happens before superseding so a rejected replacement leaves the
        // previously accepted snapshot responsible for persistence.
        enqueueStandaloneMutation(operation, task);
        standaloneSubmittedMutations++;
        StandaloneWriteTask previous = pendingStandaloneWrite;
        pendingStandaloneWrite = task;
        if (task.coalescible && previous != null
                && previous.flushSequence == task.flushSequence && previous.coalescible) {
            previous.supersedeBeforeStart();
        }
    }

    /**
     * Queues one cross-stripe clear barrier. Each POJO stripe and the standalone worker parks
     * after its previously accepted work; stripe zero performs the clear only after every
     * participant has arrived. Later tasks on every worker remain behind the barrier until the
     * clear callback has reconciled cache-visible disk state.
     */
    public void enqueueClear(StandaloneFile standaloneFile, Completion completion) {
        synchronized (standaloneTaskLock) {
            QueueSlot slot;
            try {
                slot = acquireQueueSlot(diskWorkers.length + 1);
            } catch (RejectedExecutionException e) {
                throw new CacheException("Clorine disk queue is full; clear cache entries was not accepted", e);
            }

            ClearCoordinator clear = new ClearCoordinator(standaloneFile, completion,
                    diskWorkers.length + 1);
            try {
                executeQueued(standaloneExecutor, clear.standaloneParticipant(), slot);
            } catch (RejectedExecutionException e) {
                clear.reject();
                throw standaloneQueueFull("clear cache entries", e);
            }
            for (int i = 0; i < diskWorkers.length; i++) {
                try {
                    executeQueued(diskWorkers[i].executor, clear.workerParticipant(i), slot);
                } catch (RejectedExecutionException e) {
                    clear.reject();
                    throw new CacheException("Clorine disk queue is full; clear cache entries was not accepted", e);
                }
            }

            standaloneSubmittedMutations++;
            pendingStandaloneWrite = null;
            markAllWorkersUsed();
            clear.accept();
        }
    }

    private QueueSlot acquireQueueSlot(int parts) {
        if (!pendingOperationPermits.tryAcquire()) {
            throw new RejectedExecutionException("Clorine disk queue is full");
        }
        return new QueueSlot(pendingOperationPermits, parts);
    }

    private static void executeQueued(ThreadPoolExecutor target, Runnable task, QueueSlot slot) {
        try {
            target.execute(() -> {
                // A paired clear/flush occupies one logical queue slot until both worker-side
                // barriers have started. Ordinary tasks have a single part.
                slot.partStarted();
                task.run();
            });
        } catch (RejectedExecutionException e) {
            slot.release();
            throw e;
        }
    }

    /**
     * Submits an ordinary one-part task without allocating a QueueSlot or atomic wrappers.
     * Tasks implementing {@link PermitReleasingTask} release their permit as their first action;
     * arbitrary read callbacks use one small wrapper to do the same.
     */
    private void executeQueuedSingle(ThreadPoolExecutor target, PermitReleasingTask task) {
        if (!pendingOperationPermits.tryAcquire()) {
            throw new RejectedExecutionException("Clorine disk queue is full");
        }
        try {
            target.execute(task);
        } catch (RejectedExecutionException e) {
            pendingOperationPermits.release();
            throw e;
        }
    }

    /** Arbitrary read callbacks need a wrapper because their run method does not own a permit. */
    private void executeQueuedSingle(ThreadPoolExecutor target, Runnable task) {
        if (!pendingOperationPermits.tryAcquire()) {
            throw new RejectedExecutionException("Clorine disk queue is full");
        }
        try {
            target.execute(() -> {
                pendingOperationPermits.release();
                task.run();
            });
        } catch (RejectedExecutionException e) {
            pendingOperationPermits.release();
            throw e;
        }
    }

    private void enqueueMutation(DiskWorker worker, String operation, PermitReleasingTask task) {
        try {
            executeQueuedSingle(worker.executor, task);
            markWorkerUsed(worker);
        } catch (RejectedExecutionException e) {
            throw new CacheException("Clorine disk queue is full; " + operation + " was not accepted", e);
        }
    }

    private void enqueueStandaloneMutation(String operation, PermitReleasingTask task) {
        try {
            executeQueuedSingle(standaloneExecutor, task);
        } catch (RejectedExecutionException e) {
            throw standaloneQueueFull(operation, e);
        }
    }

    private static CacheException standaloneQueueFull(String operation, RejectedExecutionException cause) {
        return new CacheException("Clorine standalone disk queue is full; " + operation + " was not accepted", cause);
    }

    /**
     * Places failure-collection barriers on participating POJO stripes and the standalone worker.
     * The decision gate makes submission
     * transactional: if either bounded queue rejects its barrier, the accepted barrier leaves
     * its failure list untouched and the call reports rejection synchronously.
     */
    public Future<Void> flushAsync() {
        synchronized (standaloneTaskLock) {
            long standaloneFlushTarget = standaloneSubmittedMutations;
            boolean includeStandalone = standaloneFlushedMutations < standaloneFlushTarget;

            // Collect participating POJO stripes without allocating a list on the 0- or
            // 1-participant fast paths, while supporting arbitrary diskWorkers.length.
            DiskWorker firstWorker = null;
            List<DiskWorker> usedWorkers = null;
            int diskWorkerCount = 0;
            for (DiskWorker worker : diskWorkers) {
                if (worker.usedSinceFlush.getAndSet(false)) {
                    if (diskWorkerCount == 0) {
                        firstWorker = worker;
                    } else {
                        if (usedWorkers == null) {
                            usedWorkers = new ArrayList<>(diskWorkers.length);
                            usedWorkers.add(firstWorker);
                        }
                        usedWorkers.add(worker);
                    }
                    diskWorkerCount++;
                }
            }

            int participantCount = diskWorkerCount + (includeStandalone ? 1 : 0);
            if (participantCount == 0) {
                // Preserve the flush-epoch boundary without starting any unused worker thread.
                flushSequence++;
                return CompletableFuture.completedFuture(null);
            }

            if (participantCount == 1) {
                CompletableFuture<Void> result = new CompletableFuture<>();
                ThreadPoolExecutor executor;
                FailureBarrierTask barrier;
                if (includeStandalone) {
                    executor = standaloneExecutor;
                    barrier = new FailureBarrierTask(standaloneFailures, result,
                            true, standaloneFlushTarget);
                } else {
                    executor = firstWorker.executor;
                    barrier = new FailureBarrierTask(firstWorker.failures, result, false, 0L);
                }
                try {
                    executeQueuedSingle(executor, barrier);
                } catch (RejectedExecutionException e) {
                    markWorkerUsedIfPresent(firstWorker);
                    if (includeStandalone) {
                        throw standaloneQueueFull("flush", e);
                    }
                    throw new CacheException("Clorine disk queue is full; flush was not accepted", e);
                }

                // Queue acceptance closes the current coalescing epoch. The task may already
                // have completed, but no later submission can enter while this monitor is held.
                flushSequence++;
                return result;
            }

            BarrierDecision decision = new BarrierDecision();
            QueueSlot slot;
            try {
                slot = acquireQueueSlot(participantCount);
            } catch (RejectedExecutionException e) {
                markWorkersUsed(firstWorker, usedWorkers);
                throw new CacheException("Clorine disk queue is full; flush was not accepted", e);
            }

            List<CompletableFuture<List<Throwable>>> results = new ArrayList<>(participantCount);
            if (includeStandalone) {
                FailureBarrierTask standaloneBarrier = new FailureBarrierTask(
                        standaloneFailures, decision, true, standaloneFlushTarget);
                try {
                    executeQueued(standaloneExecutor, standaloneBarrier, slot);
                } catch (RejectedExecutionException e) {
                    decision.reject();
                    markWorkersUsed(firstWorker, usedWorkers);
                    throw standaloneQueueFull("flush", e);
                }
                results.add(standaloneBarrier.result);
            }

            if (usedWorkers != null) {
                for (DiskWorker worker : usedWorkers) {
                    submitDiskFlushBarrier(worker, decision, slot, firstWorker, usedWorkers, results);
                }
            } else if (firstWorker != null) {
                submitDiskFlushBarrier(firstWorker, decision, slot, firstWorker, null, results);
            }

            // Every barrier is now accepted. Increment only after the complete barrier set is
            // queued so same-key write coalescing cannot cross a partially accepted flush.
            flushSequence++;
            decision.accept();

            CompletableFuture<?>[] pending = results.toArray(new CompletableFuture<?>[0]);
            return CompletableFuture.allOf(pending).thenApply(ignored -> {
                List<Throwable> failures = new ArrayList<>();
                for (CompletableFuture<List<Throwable>> result : results) {
                    failures.addAll(result.join());
                }
                if (failures.isEmpty()) {
                    return null;
                }
                CacheException combined = new CacheException(
                        failures.size() + " asynchronous disk operation(s) failed");
                for (Throwable failure : failures) {
                    combined.addSuppressed(failure);
                }
                throw combined;
            });
        }
    }

    private void submitDiskFlushBarrier(
            DiskWorker worker,
            BarrierDecision decision,
            QueueSlot slot,
            DiskWorker firstWorker,
            List<DiskWorker> usedWorkers,
            List<CompletableFuture<List<Throwable>>> results) {
        FailureBarrierTask barrier = new FailureBarrierTask(worker.failures, decision);
        try {
            executeQueued(worker.executor, barrier, slot);
        } catch (RejectedExecutionException e) {
            decision.reject();
            markWorkersUsed(firstWorker, usedWorkers);
            throw new CacheException("Clorine disk queue is full; flush was not accepted", e);
        }
        results.add(barrier.result);
    }

    private static void markWorkersUsed(DiskWorker firstWorker, List<DiskWorker> usedWorkers) {
        if (usedWorkers != null) {
            for (DiskWorker worker : usedWorkers) {
                worker.usedSinceFlush.set(true);
            }
        } else {
            markWorkerUsedIfPresent(firstWorker);
        }
    }

    public void shutdown() {
        for (DiskWorker worker : diskWorkers) {
            worker.executor.shutdown();
        }
        standaloneExecutor.shutdown();
    }

    public void awaitTermination() throws InterruptedException {
        for (DiskWorker worker : diskWorkers) {
            worker.executor.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
        }
        standaloneExecutor.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
    }

    private void recordFailure(DiskWorker worker, String message, Exception failure) {
        worker.failures.add(new CacheException(message, failure));
    }

    private void markWorkerUsed(DiskWorker worker) {
        // One successful compare-and-set per stripe and flush epoch; subsequent submissions
        // avoid contending on a coordinator-wide atomic mask.
        if (!worker.usedSinceFlush.get()) {
            worker.usedSinceFlush.compareAndSet(false, true);
        }
    }

    private void markAllWorkersUsed() {
        for (DiskWorker worker : diskWorkers) {
            worker.usedSinceFlush.set(true);
        }
    }

    private static void markWorkerUsedIfPresent(DiskWorker worker) {
        if (worker != null) {
            worker.usedSinceFlush.set(true);
        }
    }

    private void recordStandaloneFailure(String message, Exception failure) {
        standaloneFailures.add(new CacheException(message, failure));
    }

    private static int diskWorkerCount() {
        // Keep the worker pool modest for mobile and small-device deployments. Two stripes are
        // sufficient for parallel preparation without multiplying small-file worker overhead.
        int requested = Math.max(1, Math.min(2, Runtime.getRuntime().availableProcessors()));
        int count = 1;
        while ((count << 1) <= requested) {
            count <<= 1;
        }
        return count;
    }

    private DiskWorker workerForKey(String key) {
        if (key == null || diskWorkers.length == 1) {
            return diskWorkers[0];
        }
        int hash = key.hashCode();
        hash ^= hash >>> 16;
        return diskWorkers[hash & (diskWorkers.length - 1)];
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class DiskWorker {
        final int index;
        final ThreadPoolExecutor executor;
        final AtomicBoolean usedSinceFlush = new AtomicBoolean();
        /** Accessed only by this worker and its queued failure barrier. */
        final List<Throwable> failures = new ArrayList<>();

        DiskWorker(int index, int maxPendingOperations) {
            this.index = index;
            this.executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                    new ArrayBlockingQueue<>(maxPendingOperations), runnable -> {
                        Thread thread = new Thread(runnable, "clorine-disk-worker-" + index);
                        thread.setDaemon(true);
                        return thread;
                    }, new ThreadPoolExecutor.AbortPolicy());
        }
    }

    private static final class QueueSlot {
        private final Semaphore permits;
        private final AtomicInteger remainingParts;
        private final AtomicBoolean released = new AtomicBoolean();

        QueueSlot(Semaphore permits, int parts) {
            this.permits = permits;
            this.remainingParts = new AtomicInteger(parts);
        }

        void partStarted() {
            if (!released.get() && remainingParts.decrementAndGet() == 0) {
                release();
            }
        }

        void release() {
            if (released.compareAndSet(false, true)) {
                permits.release();
            }
        }
    }

    /** Marker for a single-part queued task that releases its own shared permit on start. */
    private interface PermitReleasingTask extends Runnable {
    }

    private static final class BarrierDecision {
        private final CountDownLatch decided = new CountDownLatch(1);
        private volatile boolean accepted;

        void accept() {
            accepted = true;
            decided.countDown();
        }

        void reject() {
            decided.countDown();
        }

        boolean await() {
            awaitUninterruptibly(decided);
            return accepted;
        }
    }

    private final class FailureBarrierTask implements PermitReleasingTask {
        private final List<Throwable> failures;
        private final BarrierDecision decision;
        private final CompletableFuture<List<Throwable>> result;
        private final CompletableFuture<Void> directResult;
        private final boolean tracksStandalone;
        private final long standaloneFlushTarget;

        FailureBarrierTask(List<Throwable> failures, BarrierDecision decision) {
            this(failures, decision, false, 0L);
        }

        FailureBarrierTask(List<Throwable> failures, BarrierDecision decision,
                           boolean tracksStandalone, long standaloneFlushTarget) {
            this.failures = failures;
            this.decision = decision;
            this.result = new CompletableFuture<>();
            this.directResult = null;
            this.tracksStandalone = tracksStandalone;
            this.standaloneFlushTarget = standaloneFlushTarget;
        }

        FailureBarrierTask(List<Throwable> failures, CompletableFuture<Void> directResult,
                           boolean tracksStandalone, long standaloneFlushTarget) {
            this.failures = failures;
            this.decision = null;
            this.result = null;
            this.directResult = directResult;
            this.tracksStandalone = tracksStandalone;
            this.standaloneFlushTarget = standaloneFlushTarget;
        }

        @Override
        public void run() {
            // A direct-result barrier is the single-part flush path. Multi-worker barriers use
            // QueueSlot and release their shared permit only after every participant starts.
            if (directResult != null) {
                pendingOperationPermits.release();
            }
            if (directResult != null) {
                if (failures.isEmpty()) {
                    failures.clear();
                    markStandaloneFlushed();
                    directResult.complete(null);
                    return;
                }
                CacheException combined = new CacheException(
                        failures.size() + " asynchronous disk operation(s) failed");
                for (Throwable failure : failures) {
                    combined.addSuppressed(failure);
                }
                failures.clear();
                markStandaloneFlushed();
                directResult.completeExceptionally(combined);
                return;
            }

            if (!decision.await()) {
                result.complete(Collections.emptyList());
                return;
            }
            List<Throwable> captured = failures.isEmpty()
                    ? Collections.emptyList() : new ArrayList<>(failures);
            failures.clear();
            markStandaloneFlushed();
            result.complete(captured);
        }

        private void markStandaloneFlushed() {
            if (tracksStandalone) {
                // Barriers are FIFO on the standalone executor. Store the snapshot captured
                // when this barrier was enqueued, never the live submitted count: later writes
                // may already have been accepted behind this barrier.
                standaloneFlushedMutations = standaloneFlushTarget;
            }
        }
    }

    /**
     * A parked cross-worker clear. The designated first POJO stripe performs the disk mutation
     * only after every POJO stripe and the standalone worker have drained preceding operations.
     */
    private final class ClearCoordinator {
        private final StandaloneFile standaloneFile;
        private final Completion completion;
        private final CountDownLatch participantsReady;
        private final CountDownLatch completed = new CountDownLatch(1);
        private final BarrierDecision decision = new BarrierDecision();

        ClearCoordinator(StandaloneFile standaloneFile, Completion completion, int participants) {
            this.standaloneFile = standaloneFile;
            this.completion = completion;
            this.participantsReady = new CountDownLatch(participants);
        }

        Runnable standaloneParticipant() {
            return () -> arrive(false);
        }

        Runnable workerParticipant(int index) {
            return () -> arrive(index == 0);
        }

        void accept() {
            decision.accept();
        }

        void reject() {
            decision.reject();
        }

        private void arrive(boolean performsClear) {
            if (!decision.await()) {
                return;
            }
            participantsReady.countDown();
            if (!performsClear) {
                awaitUninterruptibly(completed);
                return;
            }

            awaitUninterruptibly(participantsReady);
            performClear();
        }

        private void performClear() {
            boolean succeeded = false;
            Exception failure = null;
            boolean writeLockHeld = false;
            try {
                acquireWriteLock();
                writeLockHeld = true;
                try {
                    if (standaloneFile != null) {
                        standaloneFile.clear();
                        fileStore.updateExternalDiskBytes(0L, maxDiskBytes, evictionListener);
                    }
                    fileStore.clearEntries();
                    succeeded = true;
                } catch (Exception e) {
                    failure = e;
                }
            } finally {
                if (writeLockHeld) {
                    diskIoLock.writeLock().unlock();
                }
                if (failure != null) {
                    recordFailure(diskWorkers[0], "Asynchronous clear cache entries failed", failure);
                }
                try {
                    complete(completion, new MutationResult(null, succeeded, false,
                            succeeded ? 0L : -1L, failure));
                } finally {
                    // Keep every stripe parked through the callback so cache-visible disk-size
                    // reconciliation completes before any post-clear key operation can start.
                    completed.countDown();
                }
            }
        }
    }

    private void complete(Completion completion, MutationResult result) {
        completion.onComplete(result);
    }

    private final class WriteTask extends WriteHandle implements PermitReleasingTask {
        private final DiskWorker worker;
        private final EntryState state;
        private final File entryFile;
        private byte[] keyBytes;
        private PayloadCodec.EncodedPayload payload;
        private Completion completion;
        /** Guarded by this task's monitor; queued tasks may be replaced only before start. */
        private boolean started;

        WriteTask(DiskWorker worker, EntryState state, File entryFile, byte[] keyBytes,
                  PayloadCodec.EncodedPayload payload, long flushSequence, Completion completion) {
            super(flushSequence);
            this.worker = worker;
            this.state = state;
            this.entryFile = entryFile;
            this.keyBytes = keyBytes;
            this.payload = payload;
            this.completion = completion;
        }

        @Override
        public void run() {
            pendingOperationPermits.release();
            byte[] taskKeyBytes;
            PayloadCodec.EncodedPayload taskPayload;
            Completion taskCompletion;
            synchronized (this) {
                // Enqueue coalescers use this monitor and may replace fields only before start.
                started = true;
                taskKeyBytes = keyBytes;
                taskPayload = payload;
                taskCompletion = completion;
            }
            try {
                runWrite(taskKeyBytes, taskPayload, taskCompletion);
            } finally {
                // This task owns the transferred encoder buffer, including on supersede/failure.
                taskPayload.release();
            }
        }

        private void runWrite(byte[] taskKeyBytes, PayloadCodec.EncodedPayload taskPayload,
                              Completion taskCompletion) {
            if (isSuperseded()) {
                return;
            }

            long writtenSize = -1L;
            boolean succeeded = false;
            boolean targetMayRemain = false;
            boolean supersededAfterQueueing = false;
            boolean completionDelivered = false;
            boolean capacityExceeded = false;
            Exception failure = null;
            EntryFileIO.PreparedWrite prepared = null;
            try {
                // File creation, payload streaming and CRC computation use a private temporary
                // file and do not need to block readers of unrelated committed entries.
                prepared = fileStore.prepareWrite(entryFile, taskKeyBytes, taskPayload.data(),
                        taskPayload.length, maxDiskBytes);
            } catch (Exception prepareFailure) {
                failure = prepareFailure;
                targetMayRemain = fileStore.entryExists(entryFile);
                state.workerDiskSize = targetMayRemain ? -1L : 0L;
            }

            if (failure == null) {
                boolean committed = false;
                acquireEntryWriteLock(entryFile);
                try {
                    // A queued replacement may have superseded this write while its temporary
                    // file was being prepared. Recheck immediately before the visible commit.
                    if (isSuperseded()) {
                        supersededAfterQueueing = true;
                    } else {
                        try {
                            writtenSize = fileStore.commitPreparedWrite(prepared, state.workerDiskSize);
                            prepared = null;
                            state.workerDiskSize = writtenSize;
                            fileStore.updateEvictionIndexAfterWrite(entryFile);
                            capacityExceeded = fileStore.diskCapacityExceeded(maxDiskBytes);
                            committed = true;
                            succeeded = true;

                            // Publish the committed state before releasing the global read side.
                            // Capacity eviction and standalone accounting need the global write
                            // side, so any later eviction notification follows this callback.
                            try {
                                complete(taskCompletion, new MutationResult(this, true, false,
                                        writtenSize, null));
                            } catch (RuntimeException callbackFailure) {
                                failure = callbackFailure;
                            }
                            completionDelivered = true;
                        } catch (Exception commitFailure) {
                            failure = commitFailure;
                            targetMayRemain = fileStore.entryExists(entryFile);
                            state.workerDiskSize = targetMayRemain ? -1L : 0L;
                        }
                    }
                } finally {
                    releaseEntryWriteLock(entryFile);
                }

                if (committed && capacityExceeded) {
                    // A capacity repair can evict any key, so it takes the exclusive global
                    // barrier. Multiple writers may reach this point, but accounting is exact
                    // and the first successful repair makes later checks inexpensive no-ops.
                    try {
                        acquireWriteLock();
                        try {
                            fileStore.enforceDiskCapacity(maxDiskBytes, entryFile, evictionListener);
                        } finally {
                            diskIoLock.writeLock().unlock();
                        }
                    } catch (Exception maintenanceFailure) {
                        if (failure == null) {
                            failure = maintenanceFailure;
                        } else {
                            failure.addSuppressed(maintenanceFailure);
                        }
                        targetMayRemain = fileStore.entryExists(entryFile);
                        state.workerDiskSize = targetMayRemain ? writtenSize : 0L;
                        if (!targetMayRemain) {
                            // Normally the eviction listener has already invalidated the cache
                            // state. Repeat the idempotent notification for partial-failure paths.
                            evictionListener.onEvicted(entryFile, null);
                        }
                    }
                }
            }

            if (prepared != null) {
                fileStore.discardPreparedWrite(prepared);
            }

            if (failure != null) {
                recordFailure(worker, "Asynchronous write cache entry failed", failure);
            }
            if (supersededAfterQueueing) {
                // A superseded task has no cache-visible state to reconcile: enqueueWrite()
                // already published its replacement before setting this task's flag.
            } else if (!completionDelivered) {
                complete(taskCompletion, new MutationResult(this, succeeded, targetMayRemain, targetMayRemain ? -1L : 0L, failure));
            }
        }
    }

    private final class DeleteTask implements PermitReleasingTask {
        private final DiskWorker worker;
        private final String operation;
        private final File entryFile;
        private final EntryState state;
        private final boolean readerTrackingEnabled;
        private final Completion completion;

        DeleteTask(DiskWorker worker, String operation, File entryFile, EntryState state,
                   boolean readerTrackingEnabled, Completion completion) {
            this.worker = worker;
            this.operation = operation;
            this.entryFile = entryFile;
            this.state = state;
            this.readerTrackingEnabled = readerTrackingEnabled;
            this.completion = completion;
        }

        @Override
        public void run() {
            pendingOperationPermits.release();
            boolean succeeded = false;
            boolean targetMayRemain = false;
            Exception failure = null;
            boolean globalWriteLockHeld = false;
            boolean entryWriteLockHeld = false;
            try {
                // Cache-originated deletes are accepted only after the key is tombstoned under
                // the cache state lock. If its volatile reader count is zero, no new same-key
                // reader can start and every earlier queued operation is ahead of this task on
                // the key's serial worker. In that case, lock only this path on the global read
                // side so unrelated L2 readers and mutations can continue.
                if (readerTrackingEnabled && diskIoLock.getReadLockCount() > 0
                        && state.inFlightReads == 0) {
                    // Avoid the two-lock path when the system is otherwise idle: an uncontended
                    // global write lock is cheaper. The reader count is only a performance hint;
                    // either lock path remains correct if readers arrive immediately after this
                    // sample. Use the path lock when unrelated reads are already in flight.
                    acquireEntryWriteLock(entryFile);
                    entryWriteLockHeld = true;
                } else {
                    // Legacy/untracked callers and keys with active readers retain the original
                    // global exclusion. This waits for every reader that may hold the old file.
                    acquireWriteLock();
                    globalWriteLockHeld = true;
                }
                try {
                    fileStore.delete(entryFile);
                    state.workerDiskSize = 0L;
                    succeeded = true;
                } catch (Exception e) {
                    failure = e;
                    targetMayRemain = fileStore.entryExists(entryFile);
                    state.workerDiskSize = targetMayRemain ? -1L : 0L;
                }
            } finally {
                if (globalWriteLockHeld) {
                    diskIoLock.writeLock().unlock();
                } else if (entryWriteLockHeld) {
                    releaseEntryWriteLock(entryFile);
                }
            }

            if (failure != null) {
                recordFailure(worker, "Asynchronous " + operation + " failed", failure);
            }
            complete(completion, new MutationResult(null, succeeded, targetMayRemain, succeeded ? 0L : (targetMayRemain ? -1L : 0L), failure));
        }
    }

    /**
     * Serializes standalone namespace mutations on their dedicated worker and includes the
     * global file in shared disk-capacity accounting. Full snapshots may be supplied eagerly or
     * lazily pinned at task start; the shared write lock coordinates accounting and eviction.
     */
    private final class StandaloneWriteTask implements PermitReleasingTask {
        private final StandaloneFile standaloneFile;
        /** Encoded value bytes for an in-place patch; null for a full snapshot or clear. */
        private final byte[] payload;
        /** Stable eager snapshot for legacy callers; lazy cache snapshots use the supplier. */
        private Map<String, Object> snapshot;
        private final Object snapshotLock;
        private Supplier<Map<String, Object>> snapshotSupplier;
        private Consumer<Map<String, Object>> snapshotRelease;
        private int expectedPayloadLength;
        private final boolean clear;
        private final int valueOffset;
        private final boolean coalescible;
        private final long flushSequence;
        private Consumer<Map<String, StandaloneCodec.EncodedValueRange>> onSuccess;
        private volatile boolean superseded;
        /** Guarded by standaloneTaskLock. */
        private boolean started;

        StandaloneWriteTask(StandaloneFile standaloneFile, byte[] payload, Map<String, Object> snapshot,
                            Object snapshotLock, Supplier<Map<String, Object>> snapshotSupplier,
                            Consumer<Map<String, Object>> snapshotRelease, int expectedPayloadLength,
                            boolean clear, int valueOffset, boolean coalescible, long flushSequence,
                            Consumer<Map<String, StandaloneCodec.EncodedValueRange>> onSuccess) {
            this.standaloneFile = standaloneFile;
            this.payload = payload;
            this.snapshot = snapshot;
            this.snapshotLock = snapshotLock;
            this.snapshotSupplier = snapshotSupplier;
            this.snapshotRelease = snapshotRelease;
            this.expectedPayloadLength = expectedPayloadLength;
            this.clear = clear;
            this.valueOffset = valueOffset;
            this.coalescible = coalescible;
            this.flushSequence = flushSequence;
            this.onSuccess = onSuccess;
        }

        /**
         * Returns whether a new full snapshot in the same flush epoch may replace this task's
         * snapshot description in place. The in-place path keeps the queued task's executor
         * slot and pending-operation permit instead of submitting a replacement and removing
         * this task from the worker queue.
         */
        private boolean canCoalesceInPlace(StandaloneFile standaloneFile, Object snapshotLock,
                                           long flushSequence) {
            // Called only while standaloneTaskLock is held.
            return !started && !superseded && coalescible && !clear
                    && this.flushSequence == flushSequence
                    && this.snapshotLock == snapshotLock
                    && this.standaloneFile == standaloneFile
                    && !standaloneExecutor.isShutdown();
        }

        /** Replaces the description of a queued snapshot task; called while standaloneTaskLock is held. */
        private void coalesceInPlace(Map<String, Object> snapshot,
                                     Supplier<Map<String, Object>> snapshotSupplier,
                                     Consumer<Map<String, Object>> snapshotRelease,
                                     int expectedPayloadLength,
                                     Consumer<Map<String, StandaloneCodec.EncodedValueRange>> onSuccess) {
            this.snapshot = snapshot;
            this.snapshotSupplier = snapshotSupplier;
            this.snapshotRelease = snapshotRelease;
            this.expectedPayloadLength = expectedPayloadLength;
            this.onSuccess = onSuccess;
        }

        private void supersedeBeforeStart() {
            // Called only while standaloneTaskLock is held. A started task is allowed to finish;
            // its queued replacement will become the final durable snapshot.
            if (!started) {
                superseded = true;
                // A superseded task that is still queued would otherwise keep occupying one of
                // the bounded queue slots and one shared pending-operation permit until the
                // worker dequeues it. Under a burst of coalescing writes those dead tasks can
                // exhaust the configured limit and spuriously reject later mutations, flush
                // barriers, and clears. Remove the task from the executor queue so coalescing
                // frees its capacity immediately, and return the permit it reserved at
                // enqueue time. If remove() fails the worker already dequeued the task: run()
                // releases the permit as its first action and then skips the superseded work.
                if (standaloneExecutor.remove(this)) {
                    pendingOperationPermits.release();
                }
            }
        }

        private boolean tryStart() {
            synchronized (standaloneTaskLock) {
                if (superseded) {
                    return false;
                }
                started = true;
                return true;
            }
        }

        private void clearPendingIfCurrent() {
            synchronized (standaloneTaskLock) {
                if (pendingStandaloneWrite == this) {
                    pendingStandaloneWrite = null;
                }
            }
        }

        @Override
        public void run() {
            pendingOperationPermits.release();
            if (superseded) {
                // Superseding replaces pendingStandaloneWrite before publishing this flag. Exit
                // before acquiring the cache snapshot lock or standaloneTaskLock.
                return;
            }

            Map<String, Object> serializationSnapshot = null;
            boolean snapshotPinned = false;
            boolean taskStarted;
            if (snapshotLock != null) {
                // Enqueue/publication and task-start/pinning share the same lock order:
                // ClorineCache state lock, then standaloneTaskLock. A subsequent mutation either
                // folds into this queued task or observes the pin and copy-on-writes.
                synchronized (snapshotLock) {
                    taskStarted = tryStart();
                    if (taskStarted) {
                        // tryStart() acquires standaloneTaskLock, so every coalesced field
                        // update published before start is visible below; once started is true
                        // no further in-place coalescing can replace these fields.
                        Supplier<Map<String, Object>> supplier = snapshotSupplier;
                        serializationSnapshot = supplier != null ? supplier.get() : snapshot;
                        snapshotPinned = supplier != null;
                    }
                }
            } else {
                taskStarted = tryStart();
                if (taskStarted) {
                    serializationSnapshot = snapshot;
                }
            }
            if (!taskStarted) {
                return;
            }
            // Captured after start: in-place coalescing can no longer mutate the task.
            final int payloadLength = expectedPayloadLength;
            final Consumer<Map<String, Object>> releaseCallback = snapshotRelease;
            final Consumer<Map<String, StandaloneCodec.EncodedValueRange>> successCallback = onSuccess;

            Exception failure = null;
            byte[] writePayload = payload;
            Map<String, StandaloneCodec.EncodedValueRange> valueRanges = null;
            try {
                // Coalesced snapshots are discarded before this point. Serialize the winning
                // snapshot before taking diskIoLock so readers are not blocked by CPU work.
                if (!clear && valueOffset < 0) {
                    if (serializationSnapshot == null) {
                        throw new IllegalStateException("Standalone snapshot is missing");
                    }
                    try {
                        if (payloadLength >= StandaloneCodec.INDEXED_SNAPSHOT_MIN_BYTES) {
                            StandaloneCodec.EncodedSnapshot encoded =
                                    StandaloneCodec.encodeIndexedMap(serializationSnapshot, payloadLength);
                            writePayload = encoded.payload;
                            valueRanges = encoded.valueRanges;
                        } else {
                            writePayload = StandaloneCodec.encodeMap(serializationSnapshot, payloadLength);
                            valueRanges = Collections.emptyMap();
                        }
                    } finally {
                        if (snapshotPinned) {
                            releaseCallback.accept(serializationSnapshot);
                            snapshotPinned = false;
                        }
                    }
                }

                // A same-length in-place patch cannot change the reserved disk size. Its file
                // journal and CRC update are safe without the global I/O barrier because the
                // standalone worker is serialized and cache-wide clear parks this worker first.
                if (valueOffset >= 0) {
                    standaloneFile.updateValueInPlace(writePayload, payloadLength, valueOffset);
                } else {
                    writeSnapshotOrClear(writePayload, payloadLength);
                    if (clear) {
                        valueRanges = Collections.emptyMap();
                    }
                }
            } catch (Exception e) {
                failure = e;
            } finally {
                if (snapshotPinned) {
                    releaseCallback.accept(serializationSnapshot);
                    snapshotPinned = false;
                }
            }

            reportOutcome(failure, valueRanges, successCallback);
        }

        private void writeSnapshotOrClear(byte[] writePayload, int payloadLength) throws IOException {
            long nextSize = clear ? 0L : StandaloneFile.completeFileSize(payloadLength);
            long previousSize = updateExternalDiskBytes(nextSize);
            try {
                if (clear) {
                    standaloneFile.clear();
                } else {
                    standaloneFile.writeEncoded(writePayload);
                }
            } catch (Exception writeFailure) {
                rollbackExternalDiskBytes(previousSize, writeFailure);
                throw writeFailure;
            }
        }

        private long updateExternalDiskBytes(long nextSize) throws IOException {
            long previousSize = fileStore.tryUpdateExternalDiskBytesWithoutEviction(nextSize, maxDiskBytes);
            if (previousSize != FileStore.EXTERNAL_UPDATE_REQUIRES_EVICTION) {
                return previousSize;
            }
            // Only the over-budget path needs to block direct L2 readers and POJO commits
            // while the eviction index frees enough room.
            acquireWriteLock();
            try {
                return fileStore.updateExternalDiskBytesAndGetPrevious(
                        nextSize, maxDiskBytes, evictionListener);
            } finally {
                diskIoLock.writeLock().unlock();
            }
        }

        private void rollbackExternalDiskBytes(long previousSize, Exception writeFailure) {
            try {
                long rollbackPrevious = fileStore.tryUpdateExternalDiskBytesWithoutEviction(
                        previousSize, maxDiskBytes);
                if (rollbackPrevious != FileStore.EXTERNAL_UPDATE_REQUIRES_EVICTION) {
                    return;
                }
                acquireWriteLock();
                try {
                    fileStore.updateExternalDiskBytesAndGetPrevious(
                            previousSize, maxDiskBytes, evictionListener);
                } finally {
                    diskIoLock.writeLock().unlock();
                }
            } catch (Exception accountingFailure) {
                writeFailure.addSuppressed(accountingFailure);
            }
        }

        private void reportOutcome(
                Exception failure,
                Map<String, StandaloneCodec.EncodedValueRange> valueRanges,
                Consumer<Map<String, StandaloneCodec.EncodedValueRange>> successCallback) {
            try {
                if (failure != null) {
                    recordStandaloneFailure(clear ? "Asynchronous standalone clear failed"
                            : "Asynchronous standalone write failed", failure);
                } else if (successCallback != null) {
                    try {
                        successCallback.accept(valueRanges);
                    } catch (RuntimeException callbackFailure) {
                        recordStandaloneFailure("Standalone mutation completion callback failed", callbackFailure);
                    }
                }
            } finally {
                clearPendingIfCurrent();
            }
        }

    }


}

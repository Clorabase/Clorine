package com.clorabase.clorine.internals;

import com.clorabase.clorine.CacheException;
import com.clorabase.clorine.codecs.PayloadCodec;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Owns ordered disk execution, mutation completion, write coalescing and I/O coordination.
 * Cache-visible key versions and visibility remain owned by AcutalCache.
 */
public final class DiskCoordinator {
    public interface Completion {
        void onComplete(MutationResult result);
    }

    /**
     * Per-key disk-worker metadata; distinct from ClorineCache's cache-consistency state.
     */
    public static final class EntryState {
        public volatile long workerDiskSize = -1L;
        private WriteHandle pendingWrite;

        public EntryState() {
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
     * Immutable result passed back to ClorineCache after the worker releases the I/O lock.
     */
    public record MutationResult(WriteHandle writeHandle, boolean succeeded,
                                 boolean targetMayRemain, long diskSize, Exception failure) {
    }

    private final FileStore fileStore;
    private final long maxDiskBytes;
    private final FileStore.EvictionListener evictionListener;
    private final ThreadPoolExecutor executor;
    private final ReentrantReadWriteLock diskIoLock = new ReentrantReadWriteLock();
    private final AtomicInteger pendingMutations = new AtomicInteger();
    /** Coordinates same-flush-epoch standalone snapshot coalescing. */
    private final Object standaloneTaskLock = new Object();
    private StandaloneWriteTask pendingStandaloneWrite;
    /**
     * Accessed only by the single disk worker, including its queued flush barriers.
     */
    private final List<Throwable> diskFailures = new ArrayList<>();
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
        this.executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(maxPendingOperations), runnable -> {
            Thread thread = new Thread(runnable, "clorine-disk-worker");
            thread.setDaemon(true);
            return thread;
        }, new ThreadPoolExecutor.AbortPolicy());
    }

    public boolean hasNoPendingMutations() {
        return pendingMutations.get() == 0;
    }

    /**
     * Queued reads share the same bounded FIFO executor as disk mutations.
     */
    public void executeRead(Runnable task) throws RejectedExecutionException {
        executor.execute(task);
    }

    public boolean tryAcquireReadLock() {
        return diskIoLock.readLock().tryLock();
    }

    public void acquireReadLockInterruptibly() throws InterruptedException {
        diskIoLock.readLock().lockInterruptibly();
    }

    public void releaseReadLock() {
        diskIoLock.readLock().unlock();
    }

    public void awaitActiveReaders() {
        diskIoLock.writeLock().lock();
        diskIoLock.writeLock().unlock();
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
        final long acceptedFlushSequence = flushSequence;
        WriteTask task = new WriteTask(state, entryFile, keyBytes, payload, acceptedFlushSequence, completion);
        enqueueMutation("write cache entry", task);

        // Queue acceptance must precede superseding a predecessor. If the bounded queue rejects
        // this task, the previously accepted write remains responsible for persisting the key.
        WriteHandle previous = state.pendingWrite;
        // Publish the accepted replacement before making the predecessor observably skipped.
        // A worker that sees superseded=true can then safely omit cache completion bookkeeping.
        state.pendingWrite = task;
        if (previous != null && previous.flushSequence == acceptedFlushSequence) {
            previous.supersede();
        }
    }

    public void enqueueDelete(String operation, File entryFile, EntryState state, Completion completion) {
        DeleteTask task = new DeleteTask(operation, entryFile, state, completion);
        enqueueMutation(operation, task);
        // A queued delete separates later writes from any earlier coalescing candidate.
        state.pendingWrite = null;
    }

    public void enqueueClear(Completion completion) {
        enqueueClear(null, completion);
    }

    /** Queues a complete standalone snapshot, eligible for same-epoch write coalescing. */
    public void enqueueStandaloneWrite(StandaloneFile standaloneFile, byte[] payload,
                                       Runnable onSuccess) {
        if (standaloneFile == null || payload == null) {
            throw new IllegalArgumentException("Standalone file and payload must not be null");
        }
        enqueueStandaloneTask(new StandaloneWriteTask(standaloneFile, payload, payload.length, false,
                -1, true, flushSequence, onSuccess), "write standalone data");
    }

    /** Queues a same-size value patch, preserving its predecessor snapshot in FIFO order. */
    public void enqueueStandalonePatch(StandaloneFile standaloneFile, byte[] encodedValue,
                                       int expectedPayloadLength, int valueOffset, Runnable onSuccess) {
        if (standaloneFile == null || encodedValue == null) {
            throw new IllegalArgumentException("Standalone file and encoded value must not be null");
        }
        enqueueStandaloneTask(new StandaloneWriteTask(standaloneFile, encodedValue,
                expectedPayloadLength, false, valueOffset, false, flushSequence, onSuccess),
                "patch standalone data");
    }

    /** Queues deletion of the global standalone-value file. */
    public void enqueueStandaloneClear(StandaloneFile standaloneFile, Runnable onSuccess) {
        if (standaloneFile == null) {
            throw new IllegalArgumentException("Standalone file must not be null");
        }
        enqueueStandaloneTask(new StandaloneWriteTask(standaloneFile, null, 0, true,
                -1, true, flushSequence, onSuccess), "clear standalone data");
    }

    private void enqueueStandaloneTask(StandaloneWriteTask task, String operation) {
        synchronized (standaloneTaskLock) {
            // Queue acceptance happens before superseding so a rejected replacement leaves the
            // previously accepted snapshot responsible for persistence.
            enqueueMutation(operation, task);
            StandaloneWriteTask previous = pendingStandaloneWrite;
            pendingStandaloneWrite = task;
            if (task.coalescible && previous != null
                    && previous.flushSequence == task.flushSequence && previous.coalescible) {
                previous.supersedeBeforeStart();
            }
        }
    }

    /** Queues one clear barrier for both the POJO entry tier and standalone namespace. */
    public void enqueueClear(StandaloneFile standaloneFile, Completion completion) {
        synchronized (standaloneTaskLock) {
            // Make queue order and the standalone coalescing boundary atomic with respect to
            // concurrent standalone enqueues. A whole-cache clear separates both write epochs.
            enqueueMutation("clear cache entries", new ClearTask(standaloneFile, completion));
            pendingStandaloneWrite = null;
        }
    }

    private void enqueueMutation(String operation, Runnable task) {
        pendingMutations.incrementAndGet();
        try {
            executor.execute(task);
        } catch (RejectedExecutionException e) {
            pendingMutations.decrementAndGet();
            throw new CacheException("Clorine disk queue is full; " + operation + " was not accepted", e);
        }
    }

    public Future<Void> flushAsync() {
        FutureTask<Void> barrier = new FutureTask<>(() -> {
            if (diskFailures.isEmpty()) {
                return null;
            }
            List<Throwable> failures = new ArrayList<>(diskFailures);
            diskFailures.clear();
            CacheException combined = new CacheException(failures.size() + " asynchronous disk operation(s) failed");
            for (Throwable failure : failures) {
                combined.addSuppressed(failure);
            }
            throw combined;
        });
        try {
            executor.execute(barrier);
            // Increment only after the barrier was accepted. Later writes belong to a new epoch.
            flushSequence++;
        } catch (RejectedExecutionException e) {
            throw new CacheException("Clorine disk queue is full; flush was not accepted", e);
        }
        return barrier;
    }

    public void shutdown() {
        executor.shutdown();
    }

    public void awaitTermination() throws InterruptedException {
        executor.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
    }

    private void recordFailure(String message, Exception failure) {
        diskFailures.add(new CacheException(message, failure));
    }

    private void complete(Completion completion, MutationResult result) {
        try {
            completion.onComplete(result);
        } finally {
            pendingMutations.decrementAndGet();
        }
    }

    private final class WriteTask extends WriteHandle implements Runnable {
        private final EntryState state;
        private final File entryFile;
        private final byte[] keyBytes;
        private final PayloadCodec.EncodedPayload payload;
        private final Completion completion;

        WriteTask(EntryState state, File entryFile, byte[] keyBytes, PayloadCodec.EncodedPayload payload, long flushSequence, Completion completion) {
            super(flushSequence);
            this.state = state;
            this.entryFile = entryFile;
            this.keyBytes = keyBytes;
            this.payload = payload;
            this.completion = completion;
        }

        @Override
        public void run() {
            try {
                runWrite();
            } finally {
                // This task owns the transferred encoder buffer, including on supersede/failure.
                payload.release();
            }
        }

        private void runWrite() {
            if (isSuperseded()) {
                pendingMutations.decrementAndGet();
                return;
            }

            long writtenSize = -1L;
            boolean succeeded = false;
            boolean targetMayRemain = false;
            boolean supersededAfterQueueing = false;
            Exception failure = null;
            boolean writeLockHeld = false;
            try {
                diskIoLock.writeLock().lock();
                writeLockHeld = true;
                if (isSuperseded()) {
                    supersededAfterQueueing = true;
                } else {
                    try {
                        writtenSize = fileStore.write(entryFile, keyBytes, payload.data(), payload.length, maxDiskBytes, state.workerDiskSize, evictionListener);
                        state.workerDiskSize = writtenSize;
                        succeeded = true;
                    } catch (Exception e) {
                        failure = e;
                        targetMayRemain = fileStore.entryExists(entryFile);
                        state.workerDiskSize = targetMayRemain ? -1L : 0L;
                    }
                }
            } finally {
                if (writeLockHeld) {
                    diskIoLock.writeLock().unlock();
                }
            }

            if (failure != null) {
                recordFailure("Asynchronous write cache entry failed", failure);
            }
            if (supersededAfterQueueing) {
                // A superseded task has no cache-visible state to reconcile: enqueueWrite()
                // already published its replacement before setting this task's flag.
                pendingMutations.decrementAndGet();
            } else {
                complete(completion, new MutationResult(this, succeeded, targetMayRemain, succeeded ? writtenSize : (targetMayRemain ? -1L : 0L), failure));
            }
        }
    }

    private final class DeleteTask implements Runnable {
        private final String operation;
        private final File entryFile;
        private final EntryState state;
        private final Completion completion;

        DeleteTask(String operation, File entryFile, EntryState state, Completion completion) {
            this.operation = operation;
            this.entryFile = entryFile;
            this.state = state;
            this.completion = completion;
        }

        @Override
        public void run() {
            boolean succeeded = false;
            boolean targetMayRemain = false;
            Exception failure = null;
            boolean writeLockHeld = false;
            try {
                diskIoLock.writeLock().lock();
                writeLockHeld = true;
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
                if (writeLockHeld) {
                    diskIoLock.writeLock().unlock();
                }
            }

            if (failure != null) {
                recordFailure("Asynchronous " + operation + " failed", failure);
            }
            complete(completion, new MutationResult(null, succeeded, targetMayRemain, succeeded ? 0L : (targetMayRemain ? -1L : 0L), failure));
        }
    }

    /**
     * Serializes standalone snapshots with ordinary entry writes and includes the global file
     * in the same disk-capacity accounting. The payload is an immutable producer-owned snapshot.
     */
    private final class StandaloneWriteTask implements Runnable {
        private final StandaloneFile standaloneFile;
        private final byte[] payload;
        private final int expectedPayloadLength;
        private final boolean clear;
        private final int valueOffset;
        private final boolean coalescible;
        private final long flushSequence;
        private final Runnable onSuccess;
        private boolean superseded;
        private boolean started;

        StandaloneWriteTask(StandaloneFile standaloneFile, byte[] payload, int expectedPayloadLength,
                            boolean clear, int valueOffset, boolean coalescible,
                            long flushSequence, Runnable onSuccess) {
            this.standaloneFile = standaloneFile;
            this.payload = payload;
            this.expectedPayloadLength = expectedPayloadLength;
            this.clear = clear;
            this.valueOffset = valueOffset;
            this.coalescible = coalescible;
            this.flushSequence = flushSequence;
            this.onSuccess = onSuccess;
        }

        private void supersedeBeforeStart() {
            // Called only while standaloneTaskLock is held. A started task is allowed to finish;
            // its queued replacement will become the final durable snapshot.
            if (!started) {
                superseded = true;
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
            if (!tryStart()) {
                clearPendingIfCurrent();
                pendingMutations.decrementAndGet();
                return;
            }

            Exception failure = null;
            boolean writeLockHeld = false;
            long previousSize = -1L;
            try {
                diskIoLock.writeLock().lock();
                writeLockHeld = true;
                previousSize = standaloneFile.length();
                long nextSize = clear ? 0L : StandaloneFile.completeFileSize(expectedPayloadLength);
                fileStore.updateExternalDiskBytes(nextSize, maxDiskBytes, evictionListener);
                try {
                    if (clear) {
                        standaloneFile.clear();
                    } else if (valueOffset >= 0) {
                        standaloneFile.updateValueInPlace(payload, expectedPayloadLength, valueOffset);
                    } else {
                        standaloneFile.writeEncoded(payload);
                    }
                } catch (Exception writeFailure) {
                    try {
                        fileStore.updateExternalDiskBytes(previousSize, maxDiskBytes, evictionListener);
                    } catch (Exception accountingFailure) {
                        writeFailure.addSuppressed(accountingFailure);
                    }
                    throw writeFailure;
                }
            } catch (Exception e) {
                failure = e;
            } finally {
                if (writeLockHeld) {
                    diskIoLock.writeLock().unlock();
                }
            }

            try {
                if (failure != null) {
                    recordFailure(clear ? "Asynchronous standalone clear failed"
                            : "Asynchronous standalone write failed", failure);
                } else if (onSuccess != null) {
                    try {
                        onSuccess.run();
                    } catch (RuntimeException callbackFailure) {
                        recordFailure("Standalone mutation completion callback failed", callbackFailure);
                    }
                }
            } finally {
                clearPendingIfCurrent();
                pendingMutations.decrementAndGet();
            }
        }
    }

    private final class ClearTask implements Runnable {
        private final StandaloneFile standaloneFile;
        private final Completion completion;

        ClearTask(StandaloneFile standaloneFile, Completion completion) {
            this.standaloneFile = standaloneFile;
            this.completion = completion;
        }

        @Override
        public void run() {
            boolean succeeded = false;
            Exception failure = null;
            boolean writeLockHeld = false;
            try {
                diskIoLock.writeLock().lock();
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
            }

            if (failure != null) {
                recordFailure("Asynchronous clear cache entries failed", failure);
            }
            complete(completion, new MutationResult(null, succeeded, false, succeeded ? 0L : -1L, failure));
        }
    }
}

package com.clorabase.clorine.benchmark;

import org.ehcache.core.spi.service.ExecutionService;
import org.ehcache.spi.service.Service;
import org.ehcache.spi.service.ServiceProvider;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Ehcache {@link ExecutionService} that records the executors it hands out so
 * the benchmark can install a precise "all accepted disk writes have run"
 * barrier, the closest equivalent of Clorine's {@code flushAsync().get()}.
 *
 * <p>Ehcache's disk store submits each write as a task to a single ordered
 * executor ({@code DiskWriteThreadPool} with default writer concurrency 1).
 * Submitting a marker task to that same FIFO executor and waiting for it is
 * therefore equivalent to Clorine's flush barrier: every write accepted before
 * the barrier has completed its FileChannel write (both libraries rely on the
 * OS page cache; neither fsyncs per entry).
 *
 * <p>Barrier scope (audit fix): {@link #drain()} barriers <em>only</em> the
 * ordered disk-write pools. Scheduled and unordered pools are still handed out
 * and shut down by {@link #stop()}, but they are excluded from {@code drain()}:
 * they carry no durability contract for this benchmark, and barriering them on
 * every flush added spurious thread wakeups, {@code DelayedWorkQueue} locks,
 * and cross-pool synchronization to each measured write. {@code drain()}
 * iterates a volatile array snapshot by index, so the hot path allocates no
 * collection iterators.
 */
public final class TrackingExecutionService implements ExecutionService {
    /** Barrier body: the marker only has to run; it computes nothing. */
    private static final Runnable NOOP = () -> {};

    /** Every executor handed out; used exclusively by {@link #stop()}. */
    private final List<ExecutorService> allExecutors = new CopyOnWriteArrayList<>();

    /**
     * Ordered (FIFO disk-write) pools only — the pools {@link #drain()} must
     * barrier. Replaced atomically under {@link #orderedLock} whenever an
     * ordered pool is created (cache-manager initialization); {@link #drain()}
     * reads the snapshot without locking.
     */
    private volatile ExecutorService[] orderedExecutors = new ExecutorService[0];
    private final Object orderedLock = new Object();
    private final AtomicInteger threadIds = new AtomicInteger();

    private ThreadFactory threadFactory(String prefix) {
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + threadIds.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }

    @Override
    public ScheduledExecutorService getScheduledExecutor(String poolAlias) {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, threadFactory("ehcache-scheduled-"));
        executor.setRemoveOnCancelPolicy(true);
        allExecutors.add(executor);
        return Executors.unconfigurableScheduledExecutorService(executor);
    }

    @Override
    public ExecutorService getOrderedExecutor(String poolAlias, BlockingQueue<Runnable> queue) {
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                1, 1, 0L, TimeUnit.SECONDS, queue, threadFactory("ehcache-ordered-"));
        executor.allowCoreThreadTimeOut(false);
        allExecutors.add(executor);
        synchronized (orderedLock) {
            ExecutorService[] next = new ExecutorService[orderedExecutors.length + 1];
            System.arraycopy(orderedExecutors, 0, next, 0, orderedExecutors.length);
            next[orderedExecutors.length] = executor;
            orderedExecutors = next;
        }
        return Executors.unconfigurableExecutorService(executor);
    }

    @Override
    public ExecutorService getUnorderedExecutor(String poolAlias, BlockingQueue<Runnable> queue) {
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                1, Math.max(1, Runtime.getRuntime().availableProcessors()),
                30L, TimeUnit.SECONDS, queue, threadFactory("ehcache-unordered-"));
        allExecutors.add(executor);
        return Executors.unconfigurableExecutorService(executor);
    }

    /**
     * Waits until every task accepted by every <em>ordered disk-write</em> pool
     * so far has completed. Scheduled and unordered pools are not barriered:
     * they hold no durability-relevant work for this benchmark, and waking them
     * per flush would pollute the measurement.
     */
    public void drain() throws Exception {
        ExecutorService[] snapshot = orderedExecutors;
        for (int i = 0; i < snapshot.length; i++) {
            FutureTask<Void> barrier = new FutureTask<>(NOOP, null);
            snapshot[i].execute(barrier);
            barrier.get();
        }
    }

    @Override
    public void start(ServiceProvider<Service> serviceProvider) {
        // no-op
    }

    @Override
    public void stop() {
        for (ExecutorService executor : allExecutors) {
            executor.shutdownNow();
        }
        allExecutors.clear();
        orderedExecutors = new ExecutorService[0];
    }
}

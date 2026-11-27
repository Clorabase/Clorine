package com.clorabase.clorine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.clorabase.clorine.internals.DiskCoordinator;
import com.clorabase.clorine.internals.FileStore;
import com.clorabase.clorine.codecs.ModelFactory;
import com.clorabase.clorine.codecs.PayloadCodec;
import com.clorabase.clorine.codecs.Utf8Codec;

class DiskCoordinatorTest {
    @TempDir
    File temporaryRoot;

    @Test
    void supersededWritesSkipCompletionAndStillReleasePayloadsAndAccounting() throws Exception {
        FileStore fileStore = new FileStore(new File(temporaryRoot, "disk"));
        fileStore.initializeDiskUsage(1024L * 1024L);
        final DiskCoordinator coordinator = new DiskCoordinator(fileStore, 1024L * 1024L, 64, new FileStore.EvictionListener() {
            @Override
            public void onEvicted(File file, String embeddedKey) {
            }
        });

        final String key = "coalesced";
        final byte[] keyBytes = Utf8Codec.encodeCacheKey(key);
        final File entryFile = fileStore.fileForKey(keyBytes);
        final DiskCoordinator.EntryState state = new DiskCoordinator.EntryState();
        final AtomicInteger completionCalls = new AtomicInteger();
        final Object cacheLock = new Object();
        final List<PayloadCodec.EncodedPayload> payloads = new ArrayList<PayloadCodec.EncodedPayload>();
        boolean readLockHeld = false;
        try {
            // Hold the disk read lock so all accepted writes remain queued or blocked while
            // newer writes supersede earlier writes for the same key.
            assertTrue(coordinator.tryAcquireReadLock());
            readLockHeld = true;
            for (int i = 0; i < 32; i++) {
                TestValue value = new TestValue(i);
                PayloadCodec.EncodedPayload payload = PayloadCodec.encodeOwned(value, ModelFactory.metadata(TestValue.class));
                payloads.add(payload);
                synchronized (cacheLock) {
                    coordinator.enqueueWrite(state, entryFile, keyBytes, payload, new DiskCoordinator.Completion() {
                        @Override
                        public void onComplete(DiskCoordinator.MutationResult result) {
                            synchronized (cacheLock) {
                                coordinator.clearPendingWriteIfCurrent(state, result.writeHandle());
                                completionCalls.incrementAndGet();
                            }
                        }
                    });
                }
            }

            java.util.concurrent.Future<Void> flushed;
            synchronized (cacheLock) {
                flushed = coordinator.flushAsync();
            }
            coordinator.releaseReadLock();
            readLockHeld = false;
            flushed.get(10, TimeUnit.SECONDS);

            // Only the latest write requires cache-visible completion. Superseded writes must
            // decrement pending accounting without allocating a MutationResult or calling back.
            assertEquals(1, completionCalls.get());
            assertTrue(coordinator.hasNoPendingMutations());
            for (PayloadCodec.EncodedPayload payload : payloads) {
                assertThrows(IllegalStateException.class, payload::data);
            }

            byte[] persisted = fileStore.readPayload(key);
            assertNotNull(persisted);
            TestValue restored = new TestValue();
            PayloadCodec.decodeInto(persisted, 0, persisted.length, restored, ModelFactory.metadata(TestValue.class));
            assertEquals(31, restored.value);
        } finally {
            if (readLockHeld) {
                coordinator.releaseReadLock();
            }
            coordinator.shutdown();
            coordinator.awaitTermination();
        }
    }

    public static final class TestValue {
        int value;

        public TestValue() {
        }

        TestValue(int value) {
            this.value = value;
        }
    }
}

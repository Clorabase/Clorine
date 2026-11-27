package com.clorabase.clorine;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.Deque;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.clorabase.clorine.internals.MemoryTier;

class MemoryTierTest {
    @Test
    void getPromotesEntryAndPutEvictsLeastRecentlyUsedKey() throws InterruptedException {
        MemoryTier tier = new MemoryTier(10L);
        Value first = new Value();
        Value second = new Value();
        Value third = new Value();

        tier.putValue("first", first, 4L);
        tier.putValue("second", second, 4L);
        Thread.sleep(2L);
        assertSame(first, tier.get("first").value);

        List<String> evicted = tier.putValue("third", third, 4L);

        assertEquals(Collections.singletonList("second"), evicted);
        assertNull(tier.get("second"));
        assertSame(first, tier.get("first").value);
        assertSame(third, tier.get("third").value);
    }

    @Test
    void putInvalidatesPreviousHotEntryShortcutBeforeNextLruDecision() {
        MemoryTier tier = new MemoryTier(8L);
        Value first = new Value();
        Value second = new Value();
        Value third = new Value();

        tier.putValue("first", first, 4L);
        assertSame(first, tier.get("first").value);
        tier.putValue("second", second, 4L);
        assertSame(first, tier.get("first").value);

        List<String> evicted = tier.putValue("third", third, 4L);

        assertEquals(Collections.singletonList("second"), evicted);
        assertSame(first, tier.get("first").value);
        assertNull(tier.get("second"));
        assertSame(third, tier.get("third").value);
    }

    @Test
    void replacementUpdatesWeightInPlaceAndEvictsOtherLeastRecentlyUsedEntry() {
        MemoryTier tier = new MemoryTier(10L);
        Value original = new Value();
        Value other = new Value();
        Value replacement = new Value();

        tier.putValue("key", original, 4L);
        tier.putValue("other", other, 4L);
        List<String> evicted = tier.putValue("key", replacement, 7L);

        assertEquals(Collections.singletonList("other"), evicted);
        assertSame(replacement, tier.get("key").value);
        assertNull(tier.get("other"));
    }


    @Test
    void evictionWindowSkipsCandidatesTouchedAfterTheScan() {
        MemoryTier tier = new MemoryTier(130L);
        Value value = new Value();
        for (int i = 0; i < 130; i++) {
            tier.putValue("key-" + i, value, 1L);
        }

        assertEquals(Collections.singletonList("key-0"), tier.putValue("first-overflow", value, 1L));
        assertSame(value, tier.get("key-1").value);

        List<String> evicted = tier.putValue("second-overflow", value, 1L);

        assertEquals(Collections.singletonList("key-2"), evicted);
        assertSame(value, tier.get("key-1").value);
        assertNull(tier.get("key-2"));
    }

    @Test
    void insertionWithOlderRacingAccessTickInvalidatesCachedWindow() throws Exception {
        MemoryTier tier = new MemoryTier(130L);
        Value value = new Value();
        for (int i = 0; i < 130; i++) {
            tier.putValue("key-" + i, value, 1L);
        }
        assertEquals(Collections.singletonList("key-0"), tier.putValue("first-overflow", value, 1L));

        java.lang.reflect.Field clock = MemoryTier.class.getDeclaredField("accessClock");
        clock.setAccessible(true);
        clock.setLong(tier, 0L);

        List<String> evicted = tier.putValue("clock-rollback", value, 1L);

        assertEquals(Collections.singletonList("clock-rollback"), evicted);
        assertSame(value, tier.get("key-1").value);
    }

    @Test
    void largeEvictionExpandsCandidateWindowAndPreservesOldestFirstOrdering() {
        MemoryTier tier = new MemoryTier(2000L);
        Value value = new Value();
        for (int i = 0; i < 2000; i++) {
            tier.putValue("key-" + i, value, 1L);
        }

        List<String> evicted = tier.putValue("large", value, 1000L);

        assertEquals(1000, evicted.size());
        assertEquals("key-0", evicted.getFirst());
        assertEquals("key-999", evicted.get(999));
        assertNull(tier.get("key-999"));
        assertSame(value, tier.get("key-1000").value);
        assertSame(value, tier.get("large").value);
    }

    @Test
    void variableWeightsExpandWindowToCoverRequiredBytes() {
        MemoryTier tier = new MemoryTier(10000L);
        Value value = new Value();
        long total = 0L;
        for (int i = 0; i < 200; i++) {
            long weight = i < 100 ? 10L : 90L;
            tier.putValue("key-" + i, value, weight);
            total += weight;
        }
        assertEquals(10000L, total);

        List<String> evicted = tier.putValue("large", value, 9000L);

        assertEquals(189, evicted.size());
        assertEquals("key-0", evicted.getFirst());
        assertEquals("key-188", evicted.get(188));
        assertNull(tier.get("key-188"));
        assertSame(value, tier.get("key-189").value);
        assertSame(value, tier.get("large").value);
    }

    @Test
    void overwriteOutsideEvictionWindowPreservesCandidatesAndPublishesReplacementShortcut() throws Exception {
        MemoryTier tier = fullTierWithPrimedWindow();
        assertEquals(127, evictionWindowSize(tier));

        Value replacement = new Value();
        tier.putValue("key-129", replacement, 1L);

        assertEquals(127, evictionWindowSize(tier));
        MemoryTier.Entry replacementEntry = tier.get("key-129");
        assertSame(replacement, replacementEntry.value);
        long accessBeforeRead = replacementEntry.lastAccess;
        long clockBeforeRead = accessClock(tier);
        assertSame(replacementEntry, tier.get("key-129"));
        assertEquals(accessBeforeRead, replacementEntry.lastAccess);
        assertEquals(clockBeforeRead, accessClock(tier));

        assertEquals(Collections.singletonList("key-1"), tier.putValue("overflow-after-overwrite", new Value(), 1L));
    }

    @Test
    void removalOutsideEvictionWindowPreservesCachedCandidates() throws Exception {
        MemoryTier tier = fullTierWithPrimedWindow();
        assertEquals(127, evictionWindowSize(tier));

        tier.removeEntry("key-129");

        assertEquals(127, evictionWindowSize(tier));
        tier.putValue("key-129", new Value(), 1L);
        assertEquals(127, evictionWindowSize(tier));
        assertEquals(Collections.singletonList("key-1"), tier.putValue("overflow-after-removal", new Value(), 1L));
    }

    @Test
    void replacementOfWindowCandidateRemovesOnlyThatCandidate() throws Exception {
        MemoryTier tier = fullTierWithPrimedWindow();
        assertEquals(127, evictionWindowSize(tier));

        tier.putValue("key-1", new Value(), 1L);

        assertEquals(126, evictionWindowSize(tier));
        assertEquals(Collections.singletonList("key-2"), tier.putValue("overflow-after-candidate-replacement", new Value(), 1L));
    }

    @Test
    void removalOfWindowCandidateRemovesOnlyThatCandidate() throws Exception {
        MemoryTier tier = fullTierWithPrimedWindow();
        assertEquals(127, evictionWindowSize(tier));

        tier.removeEntry("key-1");

        assertEquals(126, evictionWindowSize(tier));
        tier.putValue("key-1", new Value(), 1L);
        assertEquals(Collections.singletonList("key-2"), tier.putValue("overflow-after-candidate-removal", new Value(), 1L));
    }

    private static MemoryTier fullTierWithPrimedWindow() {
        MemoryTier tier = new MemoryTier(130L);
        Value value = new Value();
        for (int i = 0; i < 130; i++) {
            tier.putValue("key-" + i, value, 1L);
        }
        // Evicts key-0 and leaves the next 127 oldest candidates cached.
        assertEquals(Collections.singletonList("key-0"), tier.putValue("prime", value, 1L));
        return tier;
    }

    private static int evictionWindowSize(MemoryTier tier) throws Exception {
        Field field = MemoryTier.class.getDeclaredField("evictionWindow");
        field.setAccessible(true);
        return ((Deque<?>) field.get(tier)).size();
    }

    private static long accessClock(MemoryTier tier) throws Exception {
        Field field = MemoryTier.class.getDeclaredField("accessClock");
        field.setAccessible(true);
        return field.getLong(tier);
    }

    @Test
    void oversizedReplacementRemovesExistingEntryAndTypeMismatchIsRejected() {
        MemoryTier tier = new MemoryTier(5L);
        Value original = new Value();
        tier.putValue("key", original, 4L);

        assertThrows(CacheException.class, () -> tier.putValue("key", new OtherValue(), 2L));
        assertSame(original, tier.get("key").value);

        tier.putValue("key", original, 6L);
        assertNull(tier.get("key"));
    }

    private static final class Value {

        private Value() {
        }


    }

    private static final class OtherValue {


    }
}

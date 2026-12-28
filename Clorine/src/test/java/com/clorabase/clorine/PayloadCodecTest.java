package com.clorabase.clorine;

import com.clorabase.clorine.codecs.ModelFactory;
import com.clorabase.clorine.codecs.PayloadCodec;
import com.clorabase.clorine.codecs.Utf8Codec;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.lang.reflect.Field;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class PayloadCodecTest {

    private static byte[] encode(Object model, ModelFactory.ModelMetadata metadata) {
        PayloadCodec.EncodedPayload payload = PayloadCodec.encodeOwned(model, metadata);
        try {
            return Arrays.copyOf(payload.data(), payload.length);
        } finally {
            payload.release();
        }
    }
    @Test
    void ownedPayloadTransferKeepsBuffersExclusiveUntilRelease() {
        AllValues model = new AllValues();
        model.string = "Clorine 🌱 reusable payload";
        model.bool = true;
        model.count = 42;
        model.total = 9876543210L;
        model.rate = 1.25f;
        model.small = (byte) 7;
        model.labels = new String[]{"one", "two"};
        model.flags = new boolean[]{true, false};
        model.ints = new int[]{1, 2, 3};
        model.longs = new long[]{4L, 5L};
        model.floats = new float[]{6.5f};
        model.bytes = new byte[]{8, 9};
        model.boxedBoolean = Boolean.TRUE;
        model.boxedInt = Integer.valueOf(10);
        model.boxedLong = Long.valueOf(11L);
        model.boxedFloat = Float.valueOf(12.5f);
        model.boxedByte = Byte.valueOf((byte) 13);

        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(AllValues.class);
        byte[] expected = encode(model, metadata);
        PayloadCodec.EncodedPayload first = PayloadCodec.encodeOwned(model, metadata);
        try {
            byte[] firstBuffer = first.data();
            assertEquals(expected.length, first.length);
            assertArrayEquals(expected, Arrays.copyOf(firstBuffer, first.length));

            PayloadCodec.EncodedPayload second = PayloadCodec.encodeOwned(model, metadata);
            try {
                // The first buffer belongs to the outstanding payload and must not be reused.
                assertTrue(firstBuffer != second.data(),
                        "A second encode must not mutate an outstanding payload buffer");
                assertArrayEquals(expected, Arrays.copyOf(firstBuffer, first.length));
                assertArrayEquals(expected, Arrays.copyOf(second.data(), second.length));
            } finally {
                second.release();
            }
        } finally {
            first.release();
            first.release(); // release is intentionally idempotent
        }
        assertThrows(IllegalStateException.class, () -> first.data());
    }
    @Test
    void failedEncodingAfterBufferGrowthReturnsAllReusableBuffers() throws Exception {
        clearEncoderBufferPool();
        BoundaryModel model = new BoundaryModel();
        model.s = "invalid surrogate: \uD800";
        model.bytes = new byte[8192];
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(BoundaryModel.class);

        assertThrows(CacheException.class, () -> PayloadCodec.encodeOwned(model, metadata));
        assertEquals(4096 + 16384, pooledEncoderBytes(),
                "A failed encode must recycle both the previous and current writer buffers");
        assertEquals(2, pooledEncoderBufferCount());

        model.s = "reused after failure";
        model.bytes = new byte[64];
        PayloadCodec.EncodedPayload encoded = PayloadCodec.encodeOwned(model, metadata);
        try {
            assertEquals(16384, pooledEncoderBytes(),
                    "Borrowing must decrement pooled-byte accounting for the reused buffer");
            assertTrue(encoded.length > 0);
        } finally {
            encoded.release();
        }
        assertEquals(4096 + 16384, pooledEncoderBytes());
    }

    @Test
    void encoderPoolRetainsSixtyFourDefaultBuffersWithinItsByteBudget() throws Exception {
        clearEncoderBufferPool();
        BoundaryModel model = new BoundaryModel();
        model.s = "64-buffer batch";
        model.bytes = new byte[64];
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(BoundaryModel.class);
        PayloadCodec.EncodedPayload[] payloads = new PayloadCodec.EncodedPayload[64];

        for (int i = 0; i < payloads.length; i++) {
            payloads[i] = PayloadCodec.encodeOwned(model, metadata);
        }
        for (PayloadCodec.EncodedPayload payload : payloads) {
            payload.release();
        }

        assertEquals(256 * 1024, pooledEncoderBytes(),
                "The pool should retain 64 default 4 KiB encoder buffers");
        assertEquals(64, pooledEncoderBufferCount());
        for (byte[] buffer : encoderBufferPool()) {
            assertEquals(4096, buffer.length);
        }
    }

    @Test
    void encoderPoolRemainsByteBoundedAndConsistentUnderConcurrentRelease() throws Exception {
        clearEncoderBufferPool();
        final int threadCount = 12;
        final int iterations = 200;
        final CountDownLatch ready = new CountDownLatch(threadCount);
        final CountDownLatch start = new CountDownLatch(1);
        final CountDownLatch done = new CountDownLatch(threadCount);
        final AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
        final BoundaryModel model = new BoundaryModel();
        model.s = "concurrent payload 🌱";
        model.bytes = new byte[256];
        final ModelFactory.ModelMetadata metadata = ModelFactory.metadata(BoundaryModel.class);

        for (int thread = 0; thread < threadCount; thread++) {
            Thread worker = new Thread(new Runnable() {
                @Override
                public void run() {
                    ready.countDown();
                    try {
                        start.await();
                        for (int i = 0; i < iterations; i++) {
                            PayloadCodec.EncodedPayload payload =
                                    PayloadCodec.encodeOwned(model, metadata);
                            if (payload.length <= 0) {
                                throw new AssertionError("Encoded payload must not be empty");
                            }
                            payload.release();
                        }
                    } catch (Throwable problem) {
                        failure.compareAndSet(null, problem);
                    } finally {
                        done.countDown();
                    }
                }
            }, "clorine-encoder-pool-test-" + thread);
            worker.start();
        }

        ready.await();
        start.countDown();
        done.await();
        if (failure.get() != null) {
            throw new AssertionError("Concurrent encoder pool stress failed", failure.get());
        }

        int pooledBytes = pooledEncoderBytes();
        assertTrue(pooledBytes >= 0);
        assertTrue(pooledBytes <= 256 * 1024,
                "Retained encoder buffers must stay within the 256 KiB budget");
        assertEquals(pooledBytes, sumPooledEncoderBufferBytes(),
                "The byte counter must match arrays currently available in the queue");
        assertTrue(pooledEncoderBufferCount() <= 64,
                "A 256 KiB pool of 4 KiB-minimum buffers cannot contain more than 64 arrays");
    }

    @Test
    void roundTripsEverySupportedScalarAndArrayTypeThroughPojoFields() throws Exception {
        AllValues input = new AllValues();
        input.string = "Clorine 🌱 Καλημέρα";
        input.bool = true;
        input.count = Integer.MIN_VALUE;
        input.total = Long.MAX_VALUE;
        input.rate = Float.intBitsToFloat(0x7fc01234);
        input.small = Byte.MIN_VALUE;
        input.labels = new String[]{"", "hello", "雪"};
        input.flags = new boolean[]{true, false, true};
        input.ints = new int[]{Integer.MIN_VALUE, 0, Integer.MAX_VALUE};
        input.longs = new long[]{Long.MIN_VALUE, 0L, Long.MAX_VALUE};
        input.floats = new float[]{-0.0f, Float.POSITIVE_INFINITY,
                Float.intBitsToFloat(0x7fc05678)};
        input.bytes = new byte[]{Byte.MIN_VALUE, 0, Byte.MAX_VALUE};
        input.boxedBoolean = Boolean.TRUE;
        input.boxedInt = Integer.valueOf(73);
        input.boxedLong = Long.valueOf(9000000000L);
        input.boxedFloat = Float.valueOf(1.25f);
        input.boxedByte = Byte.valueOf((byte) 9);

        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(AllValues.class);
        byte[] encoded = encode(input, metadata);
        AllValues output = ModelFactory.instantiate(AllValues.class);
        PayloadCodec.decodeInto(encoded, 0, encoded.length, output, metadata);

        assertEquals(input.string, output.string);
        assertEquals(input.bool, output.bool);
        assertEquals(input.count, output.count);
        assertEquals(input.total, output.total);
        assertEquals(input.small, output.small);
        assertEquals(input.boxedBoolean, output.boxedBoolean);
        assertEquals(input.boxedInt, output.boxedInt);
        assertEquals(input.boxedLong, output.boxedLong);
        assertEquals(input.boxedFloat, output.boxedFloat);
        assertEquals(input.boxedByte, output.boxedByte);
        assertEquals(Float.floatToRawIntBits(input.rate), Float.floatToRawIntBits(output.rate));
        assertArrayEquals(input.labels, output.labels);
        assertArrayEquals(input.flags, output.flags);
        assertArrayEquals(input.ints, output.ints);
        assertArrayEquals(input.longs, output.longs);
        assertArrayEquals(input.bytes, output.bytes);
        for (int i = 0; i < input.floats.length; i++) {
            assertEquals(Float.floatToRawIntBits(input.floats[i]),
                    Float.floatToRawIntBits(output.floats[i]));
        }
    }

    @Test
    void measuredSizeMatchesEncodedLengthForEverySupportedType() {
        AllValues model = new AllValues();
        model.string = "Clorine 🌱 Καλημέρα";
        model.bool = true;
        model.count = Integer.MIN_VALUE;
        model.total = Long.MAX_VALUE;
        model.rate = -0.0f;
        model.small = Byte.MIN_VALUE;
        model.labels = new String[]{"", "hello", "雪", "🌱"};
        model.flags = new boolean[]{true, false, true};
        model.ints = new int[]{Integer.MIN_VALUE, 0, Integer.MAX_VALUE};
        model.longs = new long[]{Long.MIN_VALUE, 0L, Long.MAX_VALUE};
        model.floats = new float[]{-0.0f, Float.POSITIVE_INFINITY};
        model.bytes = new byte[]{Byte.MIN_VALUE, 0, Byte.MAX_VALUE};
        model.boxedBoolean = Boolean.FALSE;
        model.boxedInt = Integer.valueOf(1);
        model.boxedLong = Long.valueOf(2L);
        model.boxedFloat = Float.valueOf(3.0f);
        model.boxedByte = Byte.valueOf((byte) 4);

        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(AllValues.class);
        assertEquals(encode(model, metadata).length,
                PayloadCodec.measureEncodedSize(model, metadata));
    }

    @Test
    void measuredSizeMatchesEncodedLengthAtVarintBoundaries() {
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(BoundaryModel.class);
        int[] lengths = new int[]{0, 1, 127, 128, 16383, 16384};
        for (int length : lengths) {
            BoundaryModel model = new BoundaryModel();
            model.s = repeat('x', length);
            model.bytes = new byte[length];
            assertEquals(encode(model, metadata).length,
                    PayloadCodec.measureEncodedSize(model, metadata), "length=" + length);
        }
    }

    @Test
    void onePassUtf8EncodingPreservesBytesAcrossVarintBoundaries() {
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(BoundaryModel.class);
        int[] utf8ByteLengths = new int[]{126, 127, 128, 129, 16382, 16383, 16384};

        for (int byteLength : utf8ByteLengths) {
            BoundaryModel model = new BoundaryModel();
            int fullCodePoints = byteLength / 3;
            int remainingBytes = byteLength % 3;
            StringBuilder value = new StringBuilder(fullCodePoints + remainingBytes);
            for (int i = 0; i < fullCodePoints; i++) {
                value.append('雪');
            }
            if (remainingBytes == 1) {
                value.append('a');
            } else if (remainingBytes == 2) {
                value.append('é');
            }
            model.s = value.toString();
            model.bytes = new byte[0];

            byte[] encoded = encode(model, metadata);
            assertEquals(encoded.length, PayloadCodec.measureEncodedSize(model, metadata),
                    "UTF-8 byte length=" + byteLength);
            BoundaryModel decoded = ModelFactory.instantiate(BoundaryModel.class);
            try {
                PayloadCodec.decodeInto(encoded, 0, encoded.length, decoded, metadata);
            } catch (PayloadCodec.PayloadFormatException e) {
                throw new AssertionError(e);
            }
            assertEquals(model.s, decoded.s);
        }
    }

    @Test
    void onePassUtf8EncodingKeepsSurrogatePairsTogetherAcrossChunkBoundary() throws Exception {
        BoundaryModel model = new BoundaryModel();
        model.s = repeat('a', 255) + "🌱" + repeat('雪', 257);
        model.bytes = new byte[0];
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(BoundaryModel.class);

        byte[] encoded = encode(model, metadata);
        assertEquals(encoded.length, PayloadCodec.measureEncodedSize(model, metadata));
        BoundaryModel decoded = ModelFactory.instantiate(BoundaryModel.class);
        PayloadCodec.decodeInto(encoded, 0, encoded.length, decoded, metadata);
        assertEquals(model.s, decoded.s);
    }

    @Test
    void onePassUtf8EncodingRejectsUnpairedSurrogatesInEveryPosition() {
        BoundaryModel model = new BoundaryModel();
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(BoundaryModel.class);
        model.bytes = new byte[0];
        model.s = "\uD800tail";
        CacheException leadingHigh = assertThrows(CacheException.class,
                () -> encode(model, metadata));
        assertTrue(leadingHigh.getMessage().contains("Invalid UTF-16"));
        model.s = "prefix\uDC00";
        CacheException trailingLow = assertThrows(CacheException.class,
                () -> encode(model, metadata));
        assertTrue(trailingLow.getMessage().contains("Invalid UTF-16"));
        model.s = "prefix\uD800x";
        CacheException unpairedHigh = assertThrows(CacheException.class,
                () -> encode(model, metadata));
        assertTrue(unpairedHigh.getMessage().contains("Invalid UTF-16"));
    }

    @Test
    void rejectsNullUnsupportedAndMalformedFieldValues() {
        ModelFactory.ModelMetadata nullableMetadata = ModelFactory.metadata(NullableModel.class);
        assertThrows(CacheException.class,
                () -> PayloadCodec.measureEncodedSize(new NullableModel(), nullableMetadata));
        assertThrows(CacheException.class,
                () -> encode(new NullableArrayModel(),
                        ModelFactory.metadata(NullableArrayModel.class)));
        assertThrows(CacheException.class,
                () -> ModelFactory.validate(UnsupportedModel.class));

        NullableModel malformed = new NullableModel();
        malformed.value = "bad\uD800";
        assertThrows(CacheException.class,
                () -> encode(malformed, nullableMetadata));
        malformed.value = "prefix\uDC00";
        assertThrows(CacheException.class,
                () -> encode(malformed, nullableMetadata));
    }

    @Test
    void decodesPayloadFromAnOffsetSlice() throws Exception {
        BoundaryModel input = new BoundaryModel();
        input.s = "Clorine 🌱";
        input.bytes = new byte[]{1, 2, 3};
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(BoundaryModel.class);
        byte[] encoded = encode(input, metadata);
        byte[] wrapped = new byte[encoded.length + 4];
        Arrays.fill(wrapped, (byte) 0x5A);
        System.arraycopy(encoded, 0, wrapped, 2, encoded.length);

        BoundaryModel decoded = ModelFactory.instantiate(BoundaryModel.class);
        PayloadCodec.decodeInto(wrapped, 2, encoded.length, decoded, metadata);
        assertEquals(input.s, decoded.s);
        assertArrayEquals(input.bytes, decoded.bytes);
        assertThrows(PayloadCodec.PayloadFormatException.class,
                () -> PayloadCodec.decodeInto(wrapped, -1, encoded.length, decoded, metadata));
        assertThrows(PayloadCodec.PayloadFormatException.class,
                () -> PayloadCodec.decodeInto(wrapped, 2, wrapped.length, decoded, metadata));
    }

    @Test
    void supportsModelsWithNoFieldsAndEmptyArrays() throws Exception {
        ModelFactory.ModelMetadata emptyMetadata = ModelFactory.metadata(EmptyModel.class);
        EmptyModel empty = new EmptyModel();
        byte[] emptyPayload = encode(empty, emptyMetadata);
        EmptyModel emptyOutput = ModelFactory.instantiate(EmptyModel.class);
        PayloadCodec.decodeInto(emptyPayload, 0, emptyPayload.length,
                emptyOutput, emptyMetadata);
        assertEquals(1, emptyPayload.length);
        assertEquals(0, emptyPayload[0]);

        EmptyArrays input = new EmptyArrays();
        ModelFactory.ModelMetadata arraysMetadata = ModelFactory.metadata(EmptyArrays.class);
        byte[] payload = encode(input, arraysMetadata);
        EmptyArrays output = ModelFactory.instantiate(EmptyArrays.class);
        PayloadCodec.decodeInto(payload, 0, payload.length, output, arraysMetadata);
        assertEquals(0, output.strings.length);
        assertEquals(0, output.booleans.length);
        assertEquals(0, output.ints.length);
        assertEquals(0, output.longs.length);
        assertEquals(0, output.floats.length);
        assertEquals(0, output.bytes.length);
    }

    @Test
    void precomputedUnicodeFieldNamePreservesItsUtf8WireBytesAndMeasuredSize() {
        UnicodeNameModel model = new UnicodeNameModel();
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(UnicodeNameModel.class);

        byte[] expected = new byte[]{
                1, 5, 'c', 'a', 'f', (byte) 0xC3, (byte) 0xA9, 1, 2, 'o', 'k'
        };
        byte[] encoded = encode(model, metadata);
        assertArrayEquals(expected, encoded);
        assertEquals(encoded.length, PayloadCodec.measureEncodedSize(model, metadata));
    }

    @Test
    void primitiveScalarEncodingPreservesExistingWireTagsAndLittleEndianLayout() {
        PrimitiveScalars model = new PrimitiveScalars();
        model.count = 0x01020304;
        model.enabled = true;
        model.ratio = 1.0f;
        model.small = (byte) 0xA5;
        model.total = 0x0102030405060708L;

        byte[] expected = new byte[]{
                5,
                5, 'c', 'o', 'u', 'n', 't', 3, 4, 3, 2, 1,
                7, 'e', 'n', 'a', 'b', 'l', 'e', 'd', 2, 1,
                5, 'r', 'a', 't', 'i', 'o', 5, 0, 0, (byte) 0x80, 0x3F,
                5, 's', 'm', 'a', 'l', 'l', 6, (byte) 0xA5,
                5, 't', 'o', 't', 'a', 'l', 4, 8, 7, 6, 5, 4, 3, 2, 1
        };
        assertArrayEquals(expected, encode(model,
                ModelFactory.metadata(PrimitiveScalars.class)));
    }

    @Test
    void primitiveArrayVarHandleIoPreservesExactLittleEndianWireBytes() throws Exception {
        PrimitiveArrays model = new PrimitiveArrays();
        model.floats = new float[]{-0.0f, Float.intBitsToFloat(0x7FC05678)};
        model.ints = new int[]{0x01020304, Integer.MIN_VALUE, Integer.MAX_VALUE};
        model.longs = new long[]{0x0102030405060708L, Long.MIN_VALUE};

        byte[] expected = new byte[]{
                3,
                6, 'f', 'l', 'o', 'a', 't', 's', 11, 2,
                0, 0, 0, (byte) 0x80, 0x78, 0x56, (byte) 0xC0, 0x7F,
                4, 'i', 'n', 't', 's', 9, 3,
                4, 3, 2, 1, 0, 0, 0, (byte) 0x80, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x7F,
                5, 'l', 'o', 'n', 'g', 's', 10, 2,
                8, 7, 6, 5, 4, 3, 2, 1, 0, 0, 0, 0, 0, 0, 0, (byte) 0x80
        };
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(PrimitiveArrays.class);
        byte[] encoded = encode(model, metadata);
        assertArrayEquals(expected, encoded);
        assertEquals(encoded.length, PayloadCodec.measureEncodedSize(model, metadata));

        PrimitiveArrays decoded = ModelFactory.instantiate(PrimitiveArrays.class);
        PayloadCodec.decodeInto(encoded, 0, encoded.length, decoded, metadata);
        assertArrayEquals(model.ints, decoded.ints);
        assertArrayEquals(model.longs, decoded.longs);
        for (int i = 0; i < model.floats.length; i++) {
            assertEquals(Float.floatToRawIntBits(model.floats[i]),
                    Float.floatToRawIntBits(decoded.floats[i]));
        }
    }

    @Test
    void primitiveBooleanDecodeUsesTypedFieldAccessAndRejectsInvalidWireValues() throws Exception {
        ModelFactory.ModelMetadata metadata =
                ModelFactory.metadata(PrimitiveBooleanModel.class);
        PrimitiveBooleanModel input = new PrimitiveBooleanModel();
        input.enabled = true;

        byte[] encoded = encode(input, metadata);
        PrimitiveBooleanModel output = ModelFactory.instantiate(PrimitiveBooleanModel.class);
        PayloadCodec.decodeInto(encoded, 0, encoded.length, output, metadata);
        assertTrue(output.enabled);

        // One field named "enabled", encoded as TYPE_BOOLEAN with an invalid value byte.
        byte[] malformed = new byte[]{1, 7, 'e', 'n', 'a', 'b', 'l', 'e', 'd', 2, 2};
        assertThrows(PayloadCodec.PayloadFormatException.class,
                () -> PayloadCodec.decodeInto(malformed, 0, malformed.length,
                        new PrimitiveBooleanModel(), metadata));
    }

    @Test
    void roundTripsPrivateInheritedFieldsAndSkipsStaticAndTransientFields() throws Exception {
        DerivedModel input = new DerivedModel();
        input.setInheritedName("inherited-value");
        input.count = 42;
        input.runtimeOnly = "not-persisted";
        DerivedModel.shared = "static-state";

        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(DerivedModel.class);
        byte[] payload = encode(input, metadata);
        DerivedModel output = ModelFactory.instantiate(DerivedModel.class);
        output.runtimeOnly = "constructor-instance-state";
        PayloadCodec.decodeInto(payload, 0, payload.length, output, metadata);

        assertEquals("inherited-value", output.getInheritedName());
        assertEquals(42, output.count);
        assertEquals("constructor-instance-state", output.runtimeOnly);
        assertEquals("static-state", DerivedModel.shared);
        assertEquals(2, metadata.fields.length);
    }

    @Test
    void ignoresUnknownFieldsAndRejectsIncompatibleKnownFields() throws Exception {
        BoundaryModel source = new BoundaryModel();
        source.s = "present";
        source.bytes = new byte[]{1};
        ModelFactory.ModelMetadata sourceMetadata = ModelFactory.metadata(BoundaryModel.class);
        byte[] encoded = encode(source, sourceMetadata);

        DifferentModel target = new DifferentModel();
        PayloadCodec.decodeInto(encoded, 0, encoded.length, target,
                ModelFactory.metadata(DifferentModel.class));
        assertEquals(7, target.value, "unknown fields must not overwrite constructor defaults");

        WrongTypeModel wrong = new WrongTypeModel();
        assertThrows(CacheException.class, () -> PayloadCodec.decodeInto(encoded, 0,
                encoded.length, wrong, ModelFactory.metadata(WrongTypeModel.class)));

        NarrowModel narrow = new NarrowModel();
        narrow.value = 12;
        byte[] narrowPayload = encode(narrow,
                ModelFactory.metadata(NarrowModel.class));
        assertThrows(CacheException.class, () -> PayloadCodec.decodeInto(narrowPayload, 0,
                narrowPayload.length, new WidenedModel(),
                ModelFactory.metadata(WidenedModel.class)));
    }

    @Test
    void rejectsDuplicateKnownFieldsUsingMetadataIndexes() {
        // Two values for the same known field "s".
        byte[] duplicateKnown = new byte[]{
                2,
                1, 's', 1, 1, 'a',
                1, 's', 1, 1, 'b'
        };
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(BoundaryModel.class);
        assertInvalid(duplicateKnown, new BoundaryModel(), metadata);
    }

    @Test
    void rejectsDuplicateUnknownFieldsWithLazyNameTracking() {
        // Two TYPE_INT values for the unknown field "future".
        byte[] duplicateUnknown = new byte[]{
                2,
                6, 'f', 'u', 't', 'u', 'r', 'e', 3, 1, 0, 0, 0,
                6, 'f', 'u', 't', 'u', 'r', 'e', 3, 2, 0, 0, 0
        };
        assertInvalid(duplicateUnknown, new BoundaryModel(),
                ModelFactory.metadata(BoundaryModel.class));
    }

    @Test
    void decodesReorderedKnownFieldsAndResynchronizesOnOrderedSuffix() throws Exception {
        // beta, alpha, gamma: after resolving the reordered alpha field, gamma is
        // matched directly against its cached UTF-8 bytes without decoding a String.
        byte[] reordered = new byte[]{
                3,
                4, 'b', 'e', 't', 'a', 3, 42, 0, 0, 0,
                5, 'a', 'l', 'p', 'h', 'a', 1, 1, 'x',
                5, 'g', 'a', 'm', 'm', 'a', 4, 99, 0, 0, 0, 0, 0, 0, 0
        };
        OrderedPayloadModel target = new OrderedPayloadModel();
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(OrderedPayloadModel.class);

        PayloadCodec.decodeInto(reordered, 0, reordered.length, target, metadata);

        assertEquals("x", target.alpha);
        assertEquals(42, target.beta);
        assertEquals(99L, target.gamma);
    }

    @Test
    void malformedUtf8FieldNameDoesNotMatchCachedBytesOrBypassValidation() {
        byte[] malformed = new byte[]{1, 1, (byte) 0xFF, 3, 1, 0, 0, 0};
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(OrderedPayloadModel.class);

        assertInvalid(malformed, new OrderedPayloadModel(), metadata);
    }

    @Test
    void duplicateKnownFieldsAreRejectedWhenModelHasMoreThanSixtyFourFields() {
        byte[] duplicate = new byte[]{
                2,
                7, 'f', 'i', 'e', 'l', 'd', '0', '0', 3, 1, 0, 0, 0,
                7, 'f', 'i', 'e', 'l', 'd', '0', '0', 3, 2, 0, 0, 0
        };
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(WideModel.class);
        assertEquals(65, metadata.fields.length);
        assertInvalid(duplicate, new WideModel(), metadata);
    }

    @Test
    void metadataFieldIndexesMatchDeterministicallySortedFieldArray() {
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(PrimitiveScalars.class);
        for (int i = 0; i < metadata.fields.length; i++) {
            assertEquals(i, metadata.fieldIndex(metadata.fields[i].getName()));
        }
        assertEquals(-1, metadata.fieldIndex("notAField"));
    }

    @Test
    void strictUtf8DecoderReusesBuffersAcrossSmallAndLargeUnicodeStrings() throws Exception {
        String small = "AéЖ雪🌱";
        byte[] smallBytes = small.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertEquals(small, Utf8Codec.decodeStrict(smallBytes, 0, smallBytes.length));

        String boundary = repeat('界', 5461);
        byte[] boundaryBytes = boundary.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertTrue(boundaryBytes.length <= 16 * 1024);
        assertEquals(boundary, Utf8Codec.decodeStrict(boundaryBytes, 0, boundaryBytes.length));

        String large = repeat('界', 6000);
        byte[] largeBytes = large.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertTrue(largeBytes.length > 16 * 1024);
        assertEquals(large, Utf8Codec.decodeStrict(largeBytes, 0, largeBytes.length));
    }

    @Test
    void strictUtf8DecoderRejectsMalformedInputAndResetsForNextValue() throws Exception {
        byte[] malformed = new byte[]{(byte) 0xE2, (byte) 0x82};
        assertThrows(java.nio.charset.CharacterCodingException.class,
                () -> Utf8Codec.decodeStrict(malformed, 0, malformed.length));

        String valid = "decoder-reuse-雪-🌱";
        byte[] encoded = valid.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertEquals(valid, Utf8Codec.decodeStrict(encoded, 0, encoded.length));
    }

    @Test
    void rejectsMalformedPayloads() {
        ModelFactory.ModelMetadata metadata = ModelFactory.metadata(EmptyModel.class);
        EmptyModel model = new EmptyModel();
        assertInvalid(new byte[]{(byte) 0x80, 0x00}, model, metadata);
        assertInvalid(new byte[]{1, 1, 'b', 2, 2}, model, metadata);
        assertInvalid(new byte[]{1, 1, 'b', 8, 1, 2}, model, metadata);
        assertInvalid(new byte[]{1, 1, 'x', 99}, model, metadata);
        assertInvalid(new byte[]{(byte) 0x80, (byte) 0x80, (byte) 0x80,
                (byte) 0x80, (byte) 0x80, 0}, model, metadata);
        assertInvalid(new byte[]{2, 1, 'a', 2, 0, 1, 'a', 2, 1}, model, metadata);
        assertInvalid(new byte[]{0, 0}, model, metadata);
        assertInvalid(new byte[]{1, 1, (byte) 0xC3, 1, 0}, model, metadata);
        assertInvalid(new byte[]{1, 1, 's', 1, 3, 'x'}, model, metadata);
    }

    private static String repeat(char value, int count) {
        char[] chars = new char[count];
        Arrays.fill(chars, value);
        return new String(chars);
    }

    private static void assertInvalid(byte[] bytes, Object model,
                                      ModelFactory.ModelMetadata metadata) {
        assertThrows(PayloadCodec.PayloadFormatException.class,
                () -> PayloadCodec.decodeInto(bytes, 0, bytes.length, model, metadata),
                Arrays.toString(bytes));
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentLinkedQueue<byte[]> encoderBufferPool() throws Exception {
        Field field = PayloadCodec.class.getDeclaredField("ENCODE_BUFFER_POOL");
        field.setAccessible(true);
        return (ConcurrentLinkedQueue<byte[]>) field.get(null);
    }

    private static AtomicInteger encoderPoolByteCounter() throws Exception {
        Field field = PayloadCodec.class.getDeclaredField("POOLED_ENCODE_BYTES");
        field.setAccessible(true);
        return (AtomicInteger) field.get(null);
    }

    private static void clearEncoderBufferPool() throws Exception {
        encoderBufferPool().clear();
        encoderPoolByteCounter().set(0);
    }

    private static int pooledEncoderBytes() throws Exception {
        return encoderPoolByteCounter().get();
    }

    private static int pooledEncoderBufferCount() throws Exception {
        return encoderBufferPool().size();
    }

    private static int sumPooledEncoderBufferBytes() throws Exception {
        int total = 0;
        for (byte[] buffer : encoderBufferPool()) {
            total += buffer.length;
        }
        return total;
    }

    public static class UnicodeNameModel {
        String café = "ok";

        public UnicodeNameModel() {
        }
    }

    public static class AllValues {
        private String string;
        private boolean bool;
        private int count;
        private long total;
        private float rate;
        private byte small;
        private String[] labels;
        private boolean[] flags;
        private int[] ints;
        private long[] longs;
        private float[] floats;
        private byte[] bytes;
        private Boolean boxedBoolean;
        private Integer boxedInt;
        private Long boxedLong;
        private Float boxedFloat;
        private Byte boxedByte;

        public AllValues() {
        }
    }

    public static class PrimitiveScalars {
        private int count;
        private boolean enabled;
        private float ratio;
        private byte small;
        private long total;

        public PrimitiveScalars() {
        }
    }

    public static class PrimitiveArrays {
        private float[] floats;
        private int[] ints;
        private long[] longs;

        public PrimitiveArrays() {
        }
    }

    public static class PrimitiveBooleanModel {
        private boolean enabled;

        public PrimitiveBooleanModel() {
        }
    }

    public static class BaseModel {
        private String inheritedName;
        transient String runtimeOnly = "default-runtime-state";

        public BaseModel() {
        }

        void setInheritedName(String value) {
            inheritedName = value;
        }

        String getInheritedName() {
            return inheritedName;
        }
    }

    public static class DerivedModel extends BaseModel {
        private int count;
        static String shared;

        public DerivedModel() {
        }
    }

    public static class BoundaryModel {
        String s;
        byte[] bytes;

        public BoundaryModel() {
        }
    }

    public static class NullableModel {
        String value;

        public NullableModel() {
        }
    }

    public static class NullableArrayModel {
        String[] values = new String[]{"ok", null};

        public NullableArrayModel() {
        }
    }

    public static class UnsupportedModel {
        double value = 1.0d;

        public UnsupportedModel() {
        }
    }

    public static class EmptyModel {
        public EmptyModel() {
        }
    }

    public static class EmptyArrays {
        String[] strings = new String[0];
        boolean[] booleans = new boolean[0];
        int[] ints = new int[0];
        long[] longs = new long[0];
        float[] floats = new float[0];
        byte[] bytes = new byte[0];

        public EmptyArrays() {
        }
    }

    public static class DifferentModel {
        int value = 7;

        public DifferentModel() {
        }
    }

    public static class OrderedPayloadModel {
        String alpha;
        int beta;
        long gamma;

        public OrderedPayloadModel() {
        }
    }

    public static class WideBaseModel {
        int field00;
        int field01;
        int field02;
        int field03;
        int field04;
        int field05;
        int field06;
        int field07;
        int field08;
        int field09;
        int field10;
        int field11;
        int field12;
        int field13;
        int field14;
        int field15;
        int field16;
        int field17;
        int field18;
        int field19;
        int field20;
        int field21;
        int field22;
        int field23;
        int field24;
        int field25;
        int field26;
        int field27;
        int field28;
        int field29;
        int field30;
        int field31;
        int field32;
        int field33;
        int field34;
        int field35;
        int field36;
        int field37;
        int field38;
        int field39;
        int field40;
        int field41;
        int field42;
        int field43;
        int field44;
        int field45;
        int field46;
        int field47;
        int field48;
        int field49;
        int field50;
        int field51;
        int field52;
        int field53;
        int field54;
        int field55;
        int field56;
        int field57;
        int field58;
        int field59;
        int field60;
        int field61;
        int field62;

        public WideBaseModel() {
        }
    }

    public static class WideModel extends WideBaseModel {
        int field63;
        int field64;

        public WideModel() {
        }
    }

    public static class WrongTypeModel {
        int s;

        public WrongTypeModel() {
        }
    }

    public static class NarrowModel {
        int value;

        public NarrowModel() {
        }
    }

    public static class WidenedModel {
        long value;

        public WidenedModel() {
        }
    }
}

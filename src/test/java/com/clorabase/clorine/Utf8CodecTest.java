package com.clorabase.clorine;

import com.clorabase.clorine.codecs.Utf8Codec;

import org.junit.jupiter.api.Test;

import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class Utf8CodecTest {

    @Test
    void encodesUnicodeDirectlyIntoDestinationSlice() {
        String value = "\u0000\u007F\u0080\u07FF\u0800\uFFFF\uD83C\uDF31";
        byte[] expected = value.getBytes(StandardCharsets.UTF_8);
        byte[] destination = new byte[expected.length + 4];

        assertEquals(expected.length + 2, Utf8Codec.encodeTo(value, destination, 2));
        assertArrayEquals(expected, Arrays.copyOfRange(destination, 2, 2 + expected.length));
    }

    @Test
    void cacheKeyEncodingPreservesExactUtf8BytesAndLimit() {
        String key = repeat('\u4E00', 339) + "🌱éa";
        byte[] expected = key.getBytes(StandardCharsets.UTF_8);

        Utf8Codec.validateCacheKey(key);
        assertEquals(expected.length, Utf8Codec.validateCacheKeyAndGetLength(key));
        assertArrayEquals(expected, Utf8Codec.encodeCacheKey(key));
        assertThrows(CacheException.class,
                () -> Utf8Codec.encodeCacheKey(repeat('\u4E00', 400)));
    }

    @Test
    void cacheKeyValidationScansPastLimitToReportMalformedUtf16() {
        String malformedAndOversized = repeat('\u4E00', 400) + "\uD800";
        CacheException failure = assertThrows(CacheException.class,
                () -> Utf8Codec.validateCacheKey(malformedAndOversized));
        assertTrue(failure.getMessage().contains("invalid Unicode"));
        assertThrows(CacheException.class, () -> Utf8Codec.encodeCacheKey("bad\uDC00key"));
    }

    @Test
    void strictDecoderHandlesReusableAndFallbackSizesAndResetsAfterFailure() throws Exception {
        String small = "AéЖ雪🌱";
        assertEquals(small, decode(small));

        String boundary = repeat('\u754C', 5461);
        byte[] boundaryBytes = boundary.getBytes(StandardCharsets.UTF_8);
        assertTrue(boundaryBytes.length <= 16 * 1024);
        assertEquals(boundary, Utf8Codec.decodeStrict(
                boundaryBytes, 0, boundaryBytes.length));

        String large = repeat('\u754C', 6000);
        byte[] largeBytes = large.getBytes(StandardCharsets.UTF_8);
        assertTrue(largeBytes.length > 16 * 1024);
        assertEquals(large, Utf8Codec.decodeStrict(largeBytes, 0, largeBytes.length));

        byte[][] malformed = {
                {(byte) 0xC0, (byte) 0x80},
                {(byte) 0xE2, (byte) 0x82},
                {(byte) 0xED, (byte) 0xA0, (byte) 0x80},
                {(byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80}
        };
        for (byte[] bytes : malformed) {
            assertThrows(CharacterCodingException.class,
                    () -> Utf8Codec.decodeStrict(bytes, 0, bytes.length));
        }
        assertEquals(small, decode(small));
    }

    @Test
    void strictDecoderRespectsOffsetSlices() throws Exception {
        String value = "prefix-é-雪-🌱-suffix";
        byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        byte[] wrapped = new byte[encoded.length + 6];
        Arrays.fill(wrapped, (byte) 0x5A);
        System.arraycopy(encoded, 0, wrapped, 3, encoded.length);

        assertEquals(value, Utf8Codec.decodeStrict(wrapped, 3, encoded.length));
    }

    @Test
    void asciiDetectionHonorsArraySliceBoundaries() {
        byte[] bytes = {(byte) 0xFF, 'a', 'b', 'c', (byte) 0xFF};
        assertTrue(Utf8Codec.isAsciiBytes(bytes, 1, 3));
        assertTrue(!Utf8Codec.isAsciiBytes(bytes, 0, bytes.length));
    }

    @Test
    void asciiDetectionHandlesUnalignedWordsAndEveryTailLength() {
        for (int offset = 0; offset < Long.BYTES; offset++) {
            for (int length = 0; length <= 4 * Long.BYTES + 7; length++) {
                byte[] bytes = new byte[offset + length + Long.BYTES];
                Arrays.fill(bytes, (byte) 'x');
                assertTrue(Utf8Codec.isAsciiBytes(bytes, offset, length),
                        "ASCII slice should pass for offset=" + offset + ", length=" + length);

                for (int relative = 0; relative < length; relative++) {
                    bytes[offset + relative] = (byte) 0x80;
                    assertTrue(!Utf8Codec.isAsciiBytes(bytes, offset, length),
                            "High bit should fail at relative index=" + relative
                                    + " for offset=" + offset + ", length=" + length);
                    bytes[offset + relative] = (byte) 'x';
                }

                if (offset > 0) {
                    bytes[offset - 1] = (byte) 0xFF;
                    assertTrue(Utf8Codec.isAsciiBytes(bytes, offset, length),
                            "Bytes before the slice must be ignored");
                    bytes[offset - 1] = (byte) 'x';
                }
                bytes[offset + length] = (byte) 0xFF;
                assertTrue(Utf8Codec.isAsciiBytes(bytes, offset, length),
                        "Bytes after the slice must be ignored");
            }
        }
    }

    @Test
    void asciiDetectionMatchesReferenceForRandomSlices() {
        Random random = new Random(0xC10A1E5L);
        for (int iteration = 0; iteration < 10_000; iteration++) {
            byte[] bytes = new byte[random.nextInt(257)];
            random.nextBytes(bytes);
            int offset = random.nextInt(bytes.length + 1);
            int length = random.nextInt(bytes.length - offset + 1);
            boolean expected = true;
            for (int i = offset; i < offset + length; i++) {
                if ((bytes[i] & 0x80) != 0) {
                    expected = false;
                    break;
                }
            }
            assertEquals(expected, Utf8Codec.isAsciiBytes(bytes, offset, length));
        }
    }

    private static String decode(String value) throws CharacterCodingException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return Utf8Codec.decodeStrict(bytes, 0, bytes.length);
    }

    private static String repeat(char value, int count) {
        char[] chars = new char[count];
        Arrays.fill(chars, value);
        return new String(chars);
    }
}

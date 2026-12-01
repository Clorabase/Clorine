package com.clorabase.clorine;

import com.clorabase.clorine.codecs.Utf8Codec;

import org.junit.jupiter.api.Test;

import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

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

package com.clorabase.clorine.codecs;

import com.clorabase.clorine.CacheException;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/** Shared UTF-8 key validation, direct encoding, and strict decoding. */
public final class Utf8Codec {
    private static final int MAX_CACHE_KEY_BYTES = 1024;
    private static final int INITIAL_DECODE_CHARS = 1024;
    private static final int MAX_REUSABLE_DECODE_CHARS = 16 * 1024;

    private static final ThreadLocal<CharsetDecoder> DECODER =
            ThreadLocal.withInitial(() -> StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT));

    private static final ThreadLocal<char[]> DECODE_CHARS = ThreadLocal.withInitial(() -> new char[INITIAL_DECODE_CHARS]);

    private Utf8Codec() {
    }

    /** Validates a cache key without allocating an encoded byte array. */
    public static void validateCacheKey(String key) {
        if (key == null) {
            throw new CacheException("Cache key must not be null");
        }
        if (key.isEmpty()) {
            throw new CacheException("Cache key must not be empty");
        }

        long utf8Length = 0L;
        boolean tooLong = false;
        for (int i = 0; i < key.length(); i++) {
            char current = key.charAt(i);
            if (current <= 0x7F) {
                utf8Length++;
            } else if (current <= 0x7FF) {
                utf8Length += 2;
            } else if (Character.isHighSurrogate(current)) {
                if (i + 1 >= key.length() || !Character.isLowSurrogate(key.charAt(i + 1))) {
                    throw new CacheException("Cache key contains invalid Unicode");
                }
                i++;
                utf8Length += 4;
            } else if (Character.isLowSurrogate(current)) {
                throw new CacheException("Cache key contains invalid Unicode");
            } else {
                utf8Length += 3;
            }
            if (utf8Length > MAX_CACHE_KEY_BYTES) {
                tooLong = true;
            }
        }
        if (tooLong) {
            throw new CacheException("Cache key exceeds 1,024 UTF-8 bytes");
        }
    }

    /** Validates and encodes a cache key without intermediate encoder or buffer objects. */
    public static byte[] encodeCacheKey(String key) {
        if (key == null) {
            throw new CacheException("Cache key must not be null");
        }
        int charLength = key.length();
        if (charLength == 0) {
            throw new CacheException("Cache key must not be empty");
        }
        if (charLength > MAX_CACHE_KEY_BYTES) {
            // Validate the complete string so malformed surrogates retain precedence.
            validateCacheKey(key);
        }

        int asciiLength = 0;
        for (; asciiLength < charLength; asciiLength++) {
            if (key.charAt(asciiLength) > 0x7F) {
                break;
            }
        }
        if (asciiLength == charLength) {
            return key.getBytes(StandardCharsets.UTF_8);
        }

        long utf8Length = asciiLength;
        for (int i = asciiLength; i < charLength; i++) {
            char current = key.charAt(i);
            if (current <= 0x7F) {
                utf8Length++;
            } else if (current <= 0x7FF) {
                utf8Length += 2L;
            } else if (Character.isHighSurrogate(current)) {
                if (i + 1 >= charLength || !Character.isLowSurrogate(key.charAt(i + 1))) {
                    throw new CacheException("Cache key contains invalid Unicode");
                }
                i++;
                utf8Length += 4L;
            } else if (Character.isLowSurrogate(current)) {
                throw new CacheException("Cache key contains invalid Unicode");
            } else {
                utf8Length += 3L;
            }
        }
        if (utf8Length > MAX_CACHE_KEY_BYTES) {
            throw new CacheException("Cache key exceeds 1,024 UTF-8 bytes");
        }

        byte[] encoded = new byte[(int) utf8Length];
        encodeTo(key, encoded, 0);
        return encoded;
    }

    /**
     * Encodes a previously validated string directly into the supplied byte array.
     * The destination must have room for the complete encoded value.
     *
     * @return the first unused destination offset
     */
    public static int encodeTo(String value, byte[] destination, int offset) {
        int position = offset;
        for (int i = 0; i < value.length(); i++) {
            char current = value.charAt(i);
            if (current <= 0x7F) {
                destination[position++] = (byte) current;
            } else if (current <= 0x7FF) {
                destination[position++] = (byte) (0xC0 | (current >>> 6));
                destination[position++] = (byte) (0x80 | (current & 0x3F));
            } else if (Character.isHighSurrogate(current)) {
                int codePoint = Character.toCodePoint(current, value.charAt(++i));
                destination[position++] = (byte) (0xF0 | (codePoint >>> 18));
                destination[position++] = (byte) (0x80 | ((codePoint >>> 12) & 0x3F));
                destination[position++] = (byte) (0x80 | ((codePoint >>> 6) & 0x3F));
                destination[position++] = (byte) (0x80 | (codePoint & 0x3F));
            } else {
                destination[position++] = (byte) (0xE0 | (current >>> 12));
                destination[position++] = (byte) (0x80 | ((current >>> 6) & 0x3F));
                destination[position++] = (byte) (0x80 | (current & 0x3F));
            }
        }
        return position;
    }

    public static boolean isAsciiBytes(byte[] bytes, int offset, int length) {
        int end = offset + length;
        for (int i = offset; i < end; i++) {
            if ((bytes[i] & 0x80) != 0) {
                return false;
            }
        }
        return true;
    }

    /** Strict UTF-8 decoding with bounded per-thread decoder and character-buffer reuse. */
    public static String decodeStrict(byte[] data, int offset, int length)
            throws CharacterCodingException {
        CharsetDecoder decoder = DECODER.get();
        decoder.reset();
        ByteBuffer input = ByteBuffer.wrap(data, offset, length);
        if (length > MAX_REUSABLE_DECODE_CHARS) {
            return decoder.decode(input).toString();
        }

        char[] chars = DECODE_CHARS.get();
        if (chars.length < length) {
            int capacity = chars.length;
            while (capacity < length) {
                capacity = Math.min(MAX_REUSABLE_DECODE_CHARS, capacity * 2);
            }
            chars = new char[capacity];
            DECODE_CHARS.set(chars);
        }

        CharBuffer output = CharBuffer.wrap(chars);
        CoderResult result = decoder.decode(input, output, true);
        if (result.isError()) {
            result.throwException();
        }
        if (result.isOverflow()) {
            throw new IllegalStateException("UTF-8 decode buffer capacity was insufficient");
        }
        result = decoder.flush(output);
        if (result.isError()) {
            result.throwException();
        }
        if (result.isOverflow()) {
            throw new IllegalStateException("UTF-8 decode buffer capacity was insufficient");
        }
        return new String(chars, 0, output.position());
    }
}

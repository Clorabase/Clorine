package com.clorabase.clorine.codecs;

import com.clorabase.clorine.CacheException;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.MalformedInputException;
import java.nio.charset.StandardCharsets;

/** Shared UTF-8 key validation, direct encoding, and strict decoding. */
public final class Utf8Codec {
    private static final int MAX_CACHE_KEY_BYTES = 1024;
    private static final int INITIAL_DECODE_CHARS = 1024;
    private static final int MAX_REUSABLE_DECODE_CHARS = 16 * 1024;
    private static final long ASCII_HIGH_BIT_MASK = 0x8080808080808080L;
    private static final VarHandle LONG_VIEW =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.nativeOrder());

    private static final ThreadLocal<char[]> DECODE_CHARS =
            ThreadLocal.withInitial(() -> new char[INITIAL_DECODE_CHARS]);

    private Utf8Codec() {
    }

    /** Validates a cache key without allocating an encoded byte array. */
    public static void validateCacheKey(String key) {
        validateCacheKeyAndGetLength(key);
    }

    /** Validates a cache key and returns its UTF-8 byte length without allocating the bytes. */
    public static int validateCacheKeyAndGetLength(String key) {
        if (key == null) {
            throw new CacheException("Cache key must not be null");
        }
        if (key.isEmpty()) {
            throw new CacheException("Cache key must not be empty");
        }

        return measureUtf8Bytes(
                key,
                MAX_CACHE_KEY_BYTES,
                "Cache key contains invalid Unicode",
                "Cache key exceeds 1,024 UTF-8 bytes");
    }

    /**
     * Measures the UTF-8 byte length of {@code value} while rejecting unpaired surrogates.
     * The full string is validated for malformed UTF-16 before reporting length overflow.
     */
    static int measureUtf8Bytes(String value, int maxBytes, String invalidMessage, String tooLongMessage) {
        int charLength = value.length();
        int i = 0;
        // ASCII prefix: one byte per character and no surrogate can occur here.
        while (i < charLength && value.charAt(i) <= 0x7F) {
            i++;
        }
        long utf8Length = i;
        boolean tooLong = utf8Length > maxBytes;
        for (; i < charLength; i++) {
            char current = value.charAt(i);
            if (current <= 0x7F) {
                utf8Length++;
            } else if (current <= 0x7FF) {
                utf8Length += 2L;
            } else if (Character.isHighSurrogate(current)) {
                if (i + 1 >= charLength || !Character.isLowSurrogate(value.charAt(i + 1))) {
                    throw new CacheException(invalidMessage);
                }
                i++;
                utf8Length += 4L;
            } else if (Character.isLowSurrogate(current)) {
                throw new CacheException(invalidMessage);
            } else {
                utf8Length += 3L;
            }
            if (utf8Length > maxBytes) {
                tooLong = true;
            }
        }
        if (tooLong) {
            throw new CacheException(tooLongMessage);
        }
        return (int) utf8Length;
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
        if (length < Long.BYTES) {
            for (int i = offset; i < end; i++) {
                if ((bytes[i] & 0x80) != 0) {
                    return false;
                }
            }
            return true;
        }
        if (end <= offset) {
            return true;
        }

        int index = offset;
        int lastWordStart = end - Long.BYTES;
        while (index <= lastWordStart) {
            long word = (long) LONG_VIEW.get(bytes, index);
            if ((word & ASCII_HIGH_BIT_MASK) != 0L) {
                return false;
            }
            index += Long.BYTES;
        }

        while (index < end) {
            if ((bytes[index++] & 0x80) != 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Strict UTF-8 decoding into a reusable per-thread character buffer. Rejects overlong
     * encodings, UTF-16 surrogate code points, invalid continuation bytes, truncated sequences,
     * and values above U+10FFFF, matching the platform decoder's REPORT behavior without a
     * {@code CharsetDecoder}, {@code ByteBuffer}, or {@code CharBuffer}.
     */
    public static String decodeStrict(byte[] data, int offset, int length)
            throws CharacterCodingException {
        if (offset < 0 || length < 0 || offset > data.length - length) {
            throw new IndexOutOfBoundsException();
        }
        if (length == 0) {
            return "";
        }
        char[] chars = DECODE_CHARS.get();
        if (chars.length < length) {
            if (length > MAX_REUSABLE_DECODE_CHARS) {
                chars = new char[length];
            } else {
                int capacity = chars.length;
                while (capacity < length) {
                    capacity = Math.min(MAX_REUSABLE_DECODE_CHARS, capacity * 2);
                }
                chars = new char[capacity];
                DECODE_CHARS.set(chars);
            }
        }

        int position = offset;
        int limit = offset + length;
        int out = 0;
        while (position < limit) {
            int b0 = data[position] & 0xFF;
            if (b0 < 0x80) {
                // ASCII fast path: one byte per character.
                chars[out++] = (char) b0;
                position++;
                continue;
            }
            if (b0 < 0xC2) {
                // 0x80..0xBF are continuation bytes; 0xC0/0xC1 would encode overlong values.
                throw malformed();
            }
            if (b0 < 0xE0) {
                if (limit - position < 2) {
                    throw malformed();
                }
                int b1 = data[position + 1] & 0xFF;
                if ((b1 & 0xC0) != 0x80) {
                    throw malformed();
                }
                chars[out++] = (char) (((b0 & 0x1F) << 6) | (b1 & 0x3F));
                position += 2;
                continue;
            }
            if (b0 < 0xF0) {
                if (limit - position < 3) {
                    throw malformed();
                }
                int b1 = data[position + 1] & 0xFF;
                int b2 = data[position + 2] & 0xFF;
                if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80) {
                    throw malformed();
                }
                if (b0 == 0xE0 && b1 < 0xA0) {
                    throw malformed(); // overlong
                }
                if (b0 == 0xED && b1 >= 0xA0) {
                    throw malformed(); // UTF-16 surrogate code point
                }
                chars[out++] = (char) (((b0 & 0x0F) << 12) | ((b1 & 0x3F) << 6) | (b2 & 0x3F));
                position += 3;
                continue;
            }
            if (b0 < 0xF5) {
                if (limit - position < 4) {
                    throw malformed();
                }
                int b1 = data[position + 1] & 0xFF;
                int b2 = data[position + 2] & 0xFF;
                int b3 = data[position + 3] & 0xFF;
                if ((b1 & 0xC0) != 0x80 || (b2 & 0xC0) != 0x80 || (b3 & 0xC0) != 0x80) {
                    throw malformed();
                }
                if (b0 == 0xF0 && b1 < 0x90) {
                    throw malformed(); // overlong
                }
                if (b0 == 0xF4 && b1 >= 0x90) {
                    throw malformed(); // above U+10FFFF
                }
                int codePoint = ((b0 & 0x07) << 18) | ((b1 & 0x3F) << 12)
                        | ((b2 & 0x3F) << 6) | (b3 & 0x3F);
                int codePointMinusSurrogateBase = codePoint - 0x10000;
                chars[out++] = (char) (0xD800 + (codePointMinusSurrogateBase >>> 10));
                chars[out++] = (char) (0xDC00 + (codePointMinusSurrogateBase & 0x3FF));
                position += 4;
                continue;
            }
            // 0xF5..0xFF never start a valid UTF-8 sequence.
            throw malformed();
        }
        return new String(chars, 0, out);
    }

    private static MalformedInputException malformed() {
        return new MalformedInputException(-1);
    }
}

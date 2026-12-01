package com.clorabase.clorine.codecs;

import com.clorabase.clorine.CacheException;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Explicit, bounded codec for standalone values and String-keyed maps. */
public final class StandaloneCodec {
    public static final int MAX_ENTRIES = 65536;
    public static final int MAX_STRING_BYTES = 16 * 1024 * 1024;
    private static final int MAX_DEPTH = 32;
    private static final int MAX_ARRAY_LENGTH = 1_048_576;

    private static final int NULL = 0;
    private static final int STRING = 1;
    private static final int BOOLEAN = 2;
    private static final int INTEGER = 3;
    private static final int LONG = 4;
    private static final int FLOAT = 5;
    private static final int DOUBLE = 6;
    private static final int SHORT = 7;
    private static final int BYTE = 8;
    private static final int CHARACTER = 9;
    private static final int BYTE_ARRAY = 10;
    private static final int BOOLEAN_ARRAY = 11;
    private static final int INT_ARRAY = 12;
    private static final int LONG_ARRAY = 13;
    private static final int FLOAT_ARRAY = 14;
    private static final int STRING_ARRAY = 15;
    private static final int MAP = 16;

    private StandaloneCodec() {
    }

    /** Encodes the complete standalone key/value namespace. */
    public static byte[] encodeMap(Map<String, ?> values) {
        return encodeSnapshot(values, false).payload;
    }

    /** Encodes a namespace and captures top-level value byte ranges during the same pass. */
    public static EncodedSnapshot encodeIndexedMap(Map<String, ?> values) {
        return encodeSnapshot(values, true);
    }

    private static EncodedSnapshot encodeSnapshot(Map<String, ?> values, boolean collectRanges) {
        if (values == null) {
            throw new CacheException("Standalone map must not be null");
        }
        if (values.size() > MAX_ENTRIES) {
            throw new CacheException("A map may contain at most " + MAX_ENTRIES + " entries");
        }
        StandaloneWriter writer = new StandaloneWriter();
        Map<String, EncodedValueRange> ranges = collectRanges
                ? new LinkedHashMap<String, EncodedValueRange>(capacityFor(values.size()))
                : Collections.<String, EncodedValueRange>emptyMap();
        writer.writeMap(values, 0, collectRanges ? ranges : null);
        return new EncodedSnapshot(writer.toByteArray(), collectRanges
                ? Collections.unmodifiableMap(ranges) : Collections.<String, EncodedValueRange>emptyMap());
    }

    /** Encodes one already-validated standalone value, including its type identifier. */
    public static byte[] encodeValueBytes(Object value) {
        StandaloneWriter writer = new StandaloneWriter();
        writer.writeValue(value, 0);
        return writer.toByteArray();
    }

    /** Immutable result of a single-pass indexed standalone encoding. */
    public static final class EncodedSnapshot {
        public final byte[] payload;
        public final Map<String, EncodedValueRange> valueRanges;

        private EncodedSnapshot(byte[] payload, Map<String, EncodedValueRange> valueRanges) {
            this.payload = payload;
            this.valueRanges = valueRanges;
        }
    }

    /**
     * Measures the exact encoded size without sorting keys, allocating UTF-8 byte arrays,
     * or constructing an intermediate encoded payload. Used by memory-only cache mutations.
     */
    public static int measureEncodedMapSize(Map<String, ?> values) {
        if (values == null) {
            throw new CacheException("Standalone map must not be null");
        }
        long size = measureMapSize(values, 0);
        if (size > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new CacheException("Standalone data exceeds the maximum payload size");
        }
        return (int) size;
    }

    private static long measureMapSize(Map<?, ?> values, int depth) {
        checkDepth(depth);
        if (values.size() > MAX_ENTRIES) {
            throw new CacheException("A map may contain at most " + MAX_ENTRIES + " entries");
        }
        long size = 4L;
        for (Map.Entry<?, ?> entry : values.entrySet()) {
            Object key = entry.getKey();
            if (!(key instanceof String)) {
                throw new CacheException("Map keys must be non-null strings");
            }
            String stringKey = (String) key;
            int keyUtf8Length = measureCacheKeyUtf8Length(stringKey);
            size = addMeasuredSize(size, 4L + keyUtf8Length);
            size = addMeasuredSize(size, measureValueSize(entry.getValue(), depth + 1));
        }
        return size;
    }

    /** Exact encoded byte count for one already-validated standalone value. */
    public static int measureStandaloneValueSize(Object value) {
        long size = measureValueSize(value, 1);
        if (size > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new CacheException("Standalone value exceeds the maximum payload size");
        }
        return (int) size;
    }

    /** Exact encoded byte count for one top-level key and its value, excluding the map count. */
    public static int measureStandaloneEntrySize(String key, Object value) {
        long size = 4L + measureCacheKeyUtf8Length(key) + measureValueSize(value, 1);
        if (size > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new CacheException("Standalone entry exceeds the maximum payload size");
        }
        return (int) size;
    }

    private static int measureCacheKeyUtf8Length(String key) {
        if (key == null) {
            throw new CacheException("Map keys must be non-null strings");
        }
        if (key.isEmpty()) {
            throw new CacheException("Cache key must not be empty");
        }
        long length = measureUtf8Length(key);
        if (length > 1024L) {
            throw new CacheException("Cache key exceeds 1,024 UTF-8 bytes");
        }
        return (int) length;
    }

    private static long measureValueSize(Object value, int depth) {
        checkDepth(depth);
        if (value == null) return 1L;
        if (value instanceof String) return addMeasuredSize(5L, measureUtf8Length((String) value));
        if (value instanceof Boolean || value instanceof Byte) return 2L;
        if (value instanceof Integer || value instanceof Float) return 5L;
        if (value instanceof Long || value instanceof Double) return 9L;
        if (value instanceof Short || value instanceof Character) return 3L;
        if (value instanceof byte[]) {
            int length = ((byte[]) value).length;
            checkArrayLength(length);
            return 5L + length;
        }
        if (value instanceof boolean[]) {
            int length = ((boolean[]) value).length;
            checkArrayLength(length);
            return 5L + length;
        }
        if (value instanceof int[] || value instanceof float[]) {
            int length = value instanceof int[] ? ((int[]) value).length : ((float[]) value).length;
            checkArrayLength(length);
            return 5L + (long) length * 4L;
        }
        if (value instanceof long[]) {
            int length = ((long[]) value).length;
            checkArrayLength(length);
            return 5L + (long) length * 8L;
        }
        if (value instanceof String[]) {
            String[] values = (String[]) value;
            checkArrayLength(values.length);
            long size = 5L;
            for (String element : values) {
                size = addMeasuredSize(size, element == null ? 4L : measureStringSize(element));
            }
            return size;
        }
        if (value instanceof Map<?, ?>) {
            return addMeasuredSize(1L, measureMapSize((Map<?, ?>) value, depth + 1));
        }
        throw new CacheException("Unsupported standalone value type: " + value.getClass().getName());
    }

    private static long measureStringSize(String value) {
        return addMeasuredSize(4L, measureUtf8Length(value));
    }

    private static long measureUtf8Length(String value) {
        long length = 0L;
        for (int i = 0; i < value.length(); i++) {
            char current = value.charAt(i);
            if (current <= 0x7F) {
                length++;
            } else if (current <= 0x7FF) {
                length += 2L;
            } else if (Character.isHighSurrogate(current)) {
                if (i + 1 >= value.length() || !Character.isLowSurrogate(value.charAt(i + 1))) {
                    throw new CacheException("Standalone string contains invalid Unicode");
                }
                i++;
                length += 4L;
            } else if (Character.isLowSurrogate(current)) {
                throw new CacheException("Standalone string contains invalid Unicode");
            } else {
                length += 3L;
            }
        }
        if (length > MAX_STRING_BYTES) {
            throw new CacheException("Standalone string exceeds the maximum encoded size");
        }
        return length;
    }

    private static long addMeasuredSize(long first, long second) {
        long result = first + second;
        if (result < first || result > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new CacheException("Standalone data exceeds the maximum payload size");
        }
        return result;
    }

    /** Byte range of one top-level value in an encoded standalone namespace payload. */
    public static final class EncodedValueRange {
        public final int offset;
        public final int length;

        private EncodedValueRange(int offset, int length) {
            this.offset = offset;
            this.length = length;
        }
    }

    /** One-pass decode result containing the logical values and exact stored value offsets. */
    public static final class DecodedSnapshot {
        public final Map<String, Object> values;
        public final Map<String, EncodedValueRange> valueRanges;

        private DecodedSnapshot(Map<String, Object> values,
                                Map<String, EncodedValueRange> valueRanges) {
            this.values = values;
            this.valueRanges = valueRanges;
        }
    }

    /** Decodes a complete namespace and captures top-level value offsets in the same pass. */
    public static DecodedSnapshot decodeIndexedMap(byte[] encoded) {
        if (encoded == null || encoded.length > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new CacheException("Invalid standalone payload size");
        }
        try {
            DataInputStream input = new DataInputStream(new ByteArrayInputStream(encoded));
            int count = input.readInt();
            if (count < 0 || count > MAX_ENTRIES) {
                throw new CacheException("Invalid standalone map entry count");
            }
            Map<String, Object> values = new LinkedHashMap<String, Object>(capacityFor(count));
            Map<String, EncodedValueRange> ranges = new LinkedHashMap<String, EncodedValueRange>(capacityFor(count));
            for (int index = 0; index < count; index++) {
                String key = readString(input, true);
                Utf8Codec.validateCacheKey(key);
                if (values.containsKey(key)) {
                    throw new CacheException("Duplicate standalone map key: " + key);
                }
                int start = encoded.length - input.available();
                Object value = readValue(input, 1);
                int end = encoded.length - input.available();
                values.put(key, value);
                ranges.put(key, new EncodedValueRange(start, end - start));
            }
            if (input.read() != -1) {
                throw new CacheException("Trailing bytes in standalone payload");
            }
            return new DecodedSnapshot(values, Collections.unmodifiableMap(ranges));
        } catch (IOException e) {
            throw new CacheException("Invalid standalone payload", e);
        }
    }

    /**
     * Locates the encoded bytes for a top-level key without materializing the stored values.
     * The returned range includes the value type identifier and all nested value bytes.
     */
    public static EncodedValueRange findTopLevelValueRange(byte[] encoded, String wantedKey) {
        if (wantedKey == null) {
            throw new CacheException("Standalone key must not be null");
        }
        EncodedValueRange range = indexTopLevelValues(encoded).get(wantedKey);
        if (range == null) {
            throw new CacheException("Standalone key is missing from encoded payload: " + wantedKey);
        }
        return range;
    }

    /** Builds the top-level key-to-value-offset index for a complete encoded namespace. */
    public static Map<String, EncodedValueRange> indexTopLevelValues(byte[] encoded) {
        if (encoded == null) {
            throw new CacheException("Encoded standalone payload must not be null");
        }
        try {
            DataInputStream input = new DataInputStream(new ByteArrayInputStream(encoded));
            int count = input.readInt();
            if (count < 0 || count > MAX_ENTRIES) {
                throw new CacheException("Invalid standalone map entry count");
            }
            Map<String, EncodedValueRange> ranges = new LinkedHashMap<String, EncodedValueRange>(capacityFor(count));
            for (int i = 0; i < count; i++) {
                String key = readString(input, true);
                Utf8Codec.validateCacheKey(key);
                int start = encoded.length - input.available();
                skipValue(input, 1);
                int end = encoded.length - input.available();
                if (ranges.put(key, new EncodedValueRange(start, end - start)) != null) {
                    throw new CacheException("Duplicate standalone map key: " + key);
                }
            }
            if (input.read() != -1) {
                throw new CacheException("Trailing bytes in standalone payload");
            }
            return Collections.unmodifiableMap(ranges);
        } catch (IOException e) {
            throw new CacheException("Unable to index encoded standalone payload", e);
        }
    }

    private static void skipValue(DataInputStream input, int depth) throws IOException {
        checkDepth(depth);
        int type = input.readUnsignedByte();
        switch (type) {
            case NULL:
                return;
            case STRING:
                skipString(input, false);
                return;
            case BOOLEAN:
            case BYTE:
                input.skipNBytes(1L);
                return;
            case INTEGER:
            case FLOAT:
                input.skipNBytes(4L);
                return;
            case LONG:
            case DOUBLE:
                input.skipNBytes(8L);
                return;
            case SHORT:
            case CHARACTER:
                input.skipNBytes(2L);
                return;
            case BYTE_ARRAY:
            case BOOLEAN_ARRAY: {
                int length = readArrayLength(input);
                input.skipNBytes(length);
                return;
            }
            case INT_ARRAY:
            case FLOAT_ARRAY: {
                int length = readArrayLength(input);
                input.skipNBytes((long) length * 4L);
                return;
            }
            case LONG_ARRAY: {
                int length = readArrayLength(input);
                input.skipNBytes((long) length * 8L);
                return;
            }
            case STRING_ARRAY: {
                int length = readArrayLength(input);
                for (int i = 0; i < length; i++) {
                    skipString(input, true);
                }
                return;
            }
            case MAP:
                skipMap(input, depth + 1);
                return;
            default:
                throw new CacheException("Unknown standalone type identifier: " + type);
        }
    }

    private static void skipMap(DataInputStream input, int depth) throws IOException {
        checkDepth(depth);
        int count = input.readInt();
        if (count < 0 || count > MAX_ENTRIES) {
            throw new CacheException("Invalid standalone map entry count");
        }
        for (int i = 0; i < count; i++) {
            skipString(input, true);
            skipValue(input, depth + 1);
        }
    }

    private static void skipString(DataInputStream input, boolean nullable) throws IOException {
        int length = input.readInt();
        if (nullable && length == -1) {
            return;
        }
        if (length < 0 || length > MAX_STRING_BYTES || length > input.available()) {
            throw new CacheException("Invalid standalone string length");
        }
        input.skipNBytes(length);
    }

    /** Decodes and validates the complete standalone key/value namespace. */
    public static Map<String, Object> decodeMap(byte[] encoded) {
        if (encoded == null || encoded.length > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new CacheException("Invalid standalone payload size");
        }
        try {
            DataInputStream input = new DataInputStream(new ByteArrayInputStream(encoded));
            Map<String, Object> values = readMap(input, 0);
            if (input.read() != -1) {
                throw new CacheException("Trailing bytes in standalone payload");
            }
            return values;
        } catch (IOException e) {
            throw new CacheException("Invalid standalone payload", e);
        }
    }

    /** Validates and copies one standalone value, preventing caller-owned mutable data leaking in. */
    public static Object copyValue(Object value) {
        if (value == null) {
            throw new CacheException("Cache value must not be null");
        }
        return copyValue(value, 0, true);
    }

    /**
     * Copies a value already validated and stored by Clorine. Immutable values are returned
     * directly; arrays and maps are copied recursively to preserve defensive-copy semantics.
     */
    public static Object copyStoredValue(Object value) {
        return copyValue(value, 0, false);
    }

    private static Object copyValue(Object value, int depth, boolean validate) {
        checkDepth(depth);
        if (value == null) {
            return null;
        }
        if (value instanceof String) {
            String string = (String) value;
            if (validate) {
                validateStandaloneString(string);
            }
            return string;
        }
        if (value instanceof Boolean || value instanceof Integer || value instanceof Long
                || value instanceof Float || value instanceof Double || value instanceof Short
                || value instanceof Byte || value instanceof Character) {
            return value;
        }
        if (value instanceof byte[]) {
            byte[] array = (byte[]) value;
            if (validate) checkArrayLength(array.length);
            return array.clone();
        }
        if (value instanceof boolean[]) {
            boolean[] array = (boolean[]) value;
            if (validate) checkArrayLength(array.length);
            return array.clone();
        }
        if (value instanceof int[]) {
            int[] array = (int[]) value;
            if (validate) checkArrayLength(array.length);
            return array.clone();
        }
        if (value instanceof long[]) {
            long[] array = (long[]) value;
            if (validate) checkArrayLength(array.length);
            return array.clone();
        }
        if (value instanceof float[]) {
            float[] array = (float[]) value;
            if (validate) checkArrayLength(array.length);
            return array.clone();
        }
        if (value instanceof String[]) {
            String[] array = (String[]) value;
            if (validate) {
                checkArrayLength(array.length);
                for (String element : array) {
                    if (element != null) validateStandaloneString(element);
                }
            }
            return array.clone();
        }
        if (value instanceof Map<?, ?>) {
            Map<?, ?> map = (Map<?, ?>) value;
            if (validate && map.size() > MAX_ENTRIES) {
                throw new CacheException("A map may contain at most " + MAX_ENTRIES + " entries");
            }
            Map<String, Object> copy = new LinkedHashMap<String, Object>(capacityFor(map.size()));
            if (!validate) {
                // Stored maps are validated, sorted LinkedHashMaps. Iterate entries directly to
                // avoid a temporary key list and a second hash lookup for every value.
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    copy.put((String) entry.getKey(), copyValue(entry.getValue(), depth + 1, false));
                }
                return copy;
            }

            List<String> keys = new ArrayList<String>(map.size());
            for (Object key : map.keySet()) {
                if (!(key instanceof String)) {
                    throw new CacheException("Map keys must be non-null strings");
                }
                String stringKey = (String) key;
                Utf8Codec.validateCacheKey(stringKey);
                keys.add(stringKey);
            }
            Collections.sort(keys);
            for (String stringKey : keys) {
                copy.put(stringKey, copyValue(map.get(stringKey), depth + 1, true));
            }
            return copy;
        }
        throw new CacheException("Unsupported standalone value type: " + value.getClass().getName());
    }

    private static void validateStandaloneString(String value) {
        measureUtf8Length(value);
    }

    /** Returns true when a runtime value belongs to the standalone-value format. */
    public static boolean isStandaloneValue(Object value) {
        return value instanceof String || value instanceof Boolean || value instanceof Integer
                || value instanceof Long || value instanceof Float || value instanceof Double
                || value instanceof Short || value instanceof Byte || value instanceof Character
                || value instanceof byte[] || value instanceof boolean[] || value instanceof int[]
                || value instanceof long[] || value instanceof float[] || value instanceof String[]
                || value instanceof Map<?, ?>;
    }

    /** Returns true when a requested type can be resolved from the standalone namespace. */
    public static boolean isStandaloneType(Class<?> type) {
        if (type == null) {
            return false;
        }
        if (type == Object.class || Map.class.isAssignableFrom(type)) {
            return true;
        }
        Class<?> normalized = boxed(type);
        return normalized == String.class || normalized == Boolean.class
                || normalized == Integer.class || normalized == Long.class
                || normalized == Float.class || normalized == Double.class
                || normalized == Short.class || normalized == Byte.class
                || normalized == Character.class || normalized == byte[].class
                || normalized == boolean[].class || normalized == int[].class
                || normalized == long[].class || normalized == float[].class
                || normalized == String[].class;
    }

    public static Class<?> boxed(Class<?> type) {
        if (!type.isPrimitive()) {
            return type;
        }
        if (type == boolean.class) return Boolean.class;
        if (type == int.class) return Integer.class;
        if (type == long.class) return Long.class;
        if (type == float.class) return Float.class;
        if (type == double.class) return Double.class;
        if (type == short.class) return Short.class;
        if (type == byte.class) return Byte.class;
        if (type == char.class) return Character.class;
        return type;
    }

    private static Map<String, Object> readMap(DataInputStream input, int depth)
            throws IOException {
        checkDepth(depth);
        int count = input.readInt();
        if (count < 0 || count > MAX_ENTRIES) {
            throw new CacheException("Invalid standalone map entry count");
        }
        Map<String, Object> values = new LinkedHashMap<String, Object>(capacityFor(count));
        for (int i = 0; i < count; i++) {
            String key = readString(input, true);
            Utf8Codec.validateCacheKey(key);
            if (values.containsKey(key)) {
                throw new CacheException("Duplicate standalone map key: " + key);
            }
            values.put(key, readValue(input, depth + 1));
        }
        return values;
    }

    private static Object readValue(DataInputStream input, int depth) throws IOException {
        checkDepth(depth);
        int type = input.readUnsignedByte();
        switch (type) {
            case NULL: return null;
            case STRING: return readString(input, false);
            case BOOLEAN: return readBoolean(input);
            case INTEGER: return input.readInt();
            case LONG: return input.readLong();
            case FLOAT: return Float.intBitsToFloat(input.readInt());
            case DOUBLE: return Double.longBitsToDouble(input.readLong());
            case SHORT: return input.readShort();
            case BYTE: return input.readByte();
            case CHARACTER: return input.readChar();
            case BYTE_ARRAY: {
                int length = readArrayLength(input);
                byte[] values = new byte[length];
                input.readFully(values);
                return values;
            }
            case BOOLEAN_ARRAY: {
                int length = readArrayLength(input);
                boolean[] values = new boolean[length];
                for (int i = 0; i < length; i++) values[i] = readBoolean(input);
                return values;
            }
            case INT_ARRAY: {
                int length = readArrayLength(input);
                long required = (long) length * 4L;
                if (required > input.available()) throw new CacheException("Truncated standalone array");
                int[] values = new int[length];
                for (int i = 0; i < length; i++) values[i] = input.readInt();
                return values;
            }
            case LONG_ARRAY: {
                int length = readArrayLength(input);
                long required = (long) length * 8L;
                if (required > input.available()) throw new CacheException("Truncated standalone array");
                long[] values = new long[length];
                for (int i = 0; i < length; i++) values[i] = input.readLong();
                return values;
            }
            case FLOAT_ARRAY: {
                int length = readArrayLength(input);
                long required = (long) length * 4L;
                if (required > input.available()) throw new CacheException("Truncated standalone array");
                float[] values = new float[length];
                for (int i = 0; i < length; i++) values[i] = Float.intBitsToFloat(input.readInt());
                return values;
            }
            case STRING_ARRAY: {
                int length = readArrayLength(input);
                String[] values = new String[length];
                for (int i = 0; i < length; i++) values[i] = readString(input, true);
                return values;
            }
            case MAP: return readMap(input, depth + 1);
            default: throw new CacheException("Unknown standalone type identifier: " + type);
        }
    }

    private static String readString(DataInputStream input, boolean nullable) throws IOException {
        int length = input.readInt();
        if (nullable && length == -1) return null;
        if (length < 0 || length > MAX_STRING_BYTES || length > input.available()) {
            throw new CacheException("Invalid standalone string length");
        }
        byte[] encoded = new byte[length];
        input.readFully(encoded);
        if (Utf8Codec.isAsciiBytes(encoded, 0, encoded.length)) {
            return new String(encoded, StandardCharsets.ISO_8859_1);
        }
        try {
            return Utf8Codec.decodeStrict(encoded, 0, encoded.length);
        } catch (CharacterCodingException e) {
            throw new CacheException("Standalone string contains invalid UTF-8", e);
        }
    }

    private static boolean readBoolean(DataInputStream input) throws IOException {
        int value = input.readUnsignedByte();
        if (value != 0 && value != 1) {
            throw new CacheException("Invalid Boolean value in standalone payload");
        }
        return value == 1;
    }

    private static int readArrayLength(DataInputStream input) throws IOException {
        int length = input.readInt();
        checkArrayLength(length);
        return length;
    }

    private static void checkArrayLength(int length) {
        if (length < 0 || length > MAX_ARRAY_LENGTH) {
            throw new CacheException("Invalid standalone array length");
        }
    }

    private static void checkDepth(int depth) {
        if (depth > MAX_DEPTH) {
            throw new CacheException("Standalone maps may be nested at most " + MAX_DEPTH + " levels");
        }
    }

    private static int capacityFor(int size) {
        if (size < 3) return size + 1;
        return (int) Math.min(Integer.MAX_VALUE - 8L, (long) (size / 0.75f) + 1L);
    }

    /** Unsynchronized growable big-endian writer for standalone payloads. */
    private static final class StandaloneWriter {
        private byte[] buffer = new byte[256];
        private int size;

        void writeMap(Map<?, ?> values, int depth, Map<String, EncodedValueRange> ranges) {
            checkDepth(depth);
            if (values.size() > MAX_ENTRIES) {
                throw new CacheException("A map may contain at most " + MAX_ENTRIES + " entries");
            }
            List<String> keys = new ArrayList<String>(values.size());
            boolean alreadySorted = values instanceof LinkedHashMap<?, ?>;
            String previousKey = null;
            for (Object key : values.keySet()) {
                if (!(key instanceof String)) {
                    throw new CacheException("Map keys must be non-null strings");
                }
                String stringKey = (String) key;
                if (alreadySorted && previousKey != null && previousKey.compareTo(stringKey) > 0) {
                    alreadySorted = false;
                }
                previousKey = stringKey;
                keys.add(stringKey);
            }
            if (!alreadySorted) Collections.sort(keys);
            writeInt(keys.size());
            for (String key : keys) {
                writeCacheKey(key);
                int start = size;
                writeValue(values.get(key), depth + 1);
                if (ranges != null) {
                    ranges.put(key, new EncodedValueRange(start, size - start));
                }
            }
        }

        void writeValue(Object value, int depth) {
            checkDepth(depth);
            if (value == null) {
                writeByte(NULL);
            } else if (value instanceof String) {
                writeByte(STRING);
                writeString((String) value);
            } else if (value instanceof Boolean) {
                writeByte(BOOLEAN);
                writeByte((Boolean) value ? 1 : 0);
            } else if (value instanceof Integer) {
                writeByte(INTEGER);
                writeInt((Integer) value);
            } else if (value instanceof Long) {
                writeByte(LONG);
                writeLong((Long) value);
            } else if (value instanceof Float) {
                writeByte(FLOAT);
                writeInt(Float.floatToRawIntBits((Float) value));
            } else if (value instanceof Double) {
                writeByte(DOUBLE);
                writeLong(Double.doubleToRawLongBits((Double) value));
            } else if (value instanceof Short) {
                writeByte(SHORT);
                writeShort((Short) value);
            } else if (value instanceof Byte) {
                writeByte(BYTE);
                writeByte((Byte) value);
            } else if (value instanceof Character) {
                writeByte(CHARACTER);
                writeShort((Character) value);
            } else if (value instanceof byte[]) {
                byte[] values = (byte[]) value;
                checkArrayLength(values.length);
                writeByte(BYTE_ARRAY);
                writeInt(values.length);
                writeBytes(values);
            } else if (value instanceof boolean[]) {
                boolean[] values = (boolean[]) value;
                checkArrayLength(values.length);
                writeByte(BOOLEAN_ARRAY);
                writeInt(values.length);
                for (boolean element : values) writeByte(element ? 1 : 0);
            } else if (value instanceof int[]) {
                int[] values = (int[]) value;
                checkArrayLength(values.length);
                writeByte(INT_ARRAY);
                writeInt(values.length);
                for (int element : values) writeInt(element);
            } else if (value instanceof long[]) {
                long[] values = (long[]) value;
                checkArrayLength(values.length);
                writeByte(LONG_ARRAY);
                writeInt(values.length);
                for (long element : values) writeLong(element);
            } else if (value instanceof float[]) {
                float[] values = (float[]) value;
                checkArrayLength(values.length);
                writeByte(FLOAT_ARRAY);
                writeInt(values.length);
                for (float element : values) writeInt(Float.floatToRawIntBits(element));
            } else if (value instanceof String[]) {
                String[] values = (String[]) value;
                checkArrayLength(values.length);
                writeByte(STRING_ARRAY);
                writeInt(values.length);
                for (String element : values) {
                    if (element == null) writeInt(-1);
                    else writeString(element);
                }
            } else if (value instanceof Map<?, ?>) {
                writeByte(MAP);
                writeMap((Map<?, ?>) value, depth + 1, null);
            } else {
                throw new CacheException("Unsupported standalone value type: " + value.getClass().getName());
            }
        }

        private void writeCacheKey(String value) {
            int utf8Length = measureCacheKeyUtf8Length(value);
            writeLengthPrefixedUtf8(value, utf8Length);
        }

        private void writeString(String value) {
            long measuredLength = measureUtf8Length(value);
            writeLengthPrefixedUtf8(value, (int) measuredLength);
        }

        private void writeLengthPrefixedUtf8(String value, int utf8Length) {
            ensureCapacity(4 + utf8Length);
            writeIntRaw(utf8Length);
            int end = Utf8Codec.encodeTo(value, buffer, size);
            if (end != size + utf8Length) {
                throw new CacheException("Unable to encode standalone string");
            }
            size = end;
        }

        private void writeByte(int value) {
            ensureCapacity(1);
            buffer[size++] = (byte) value;
        }

        private void writeShort(int value) {
            ensureCapacity(2);
            buffer[size++] = (byte) (value >>> 8);
            buffer[size++] = (byte) value;
        }

        private void writeInt(int value) {
            ensureCapacity(4);
            writeIntRaw(value);
        }

        private void writeIntRaw(int value) {
            buffer[size++] = (byte) (value >>> 24);
            buffer[size++] = (byte) (value >>> 16);
            buffer[size++] = (byte) (value >>> 8);
            buffer[size++] = (byte) value;
        }

        private void writeLong(long value) {
            ensureCapacity(8);
            buffer[size++] = (byte) (value >>> 56);
            buffer[size++] = (byte) (value >>> 48);
            buffer[size++] = (byte) (value >>> 40);
            buffer[size++] = (byte) (value >>> 32);
            buffer[size++] = (byte) (value >>> 24);
            buffer[size++] = (byte) (value >>> 16);
            buffer[size++] = (byte) (value >>> 8);
            buffer[size++] = (byte) value;
        }

        private void writeBytes(byte[] values) {
            ensureCapacity(values.length);
            System.arraycopy(values, 0, buffer, size, values.length);
            size += values.length;
        }

        private void ensureCapacity(int additionalBytes) {
            long required = (long) size + additionalBytes;
            if (additionalBytes < 0 || required > PayloadCodec.MAX_PAYLOAD_SIZE) {
                throw new CacheException("Standalone data exceeds the maximum payload size");
            }
            if (required <= buffer.length) return;
            int capacity = buffer.length;
            while (capacity < required) {
                int next = capacity << 1;
                if (next <= capacity || next > PayloadCodec.MAX_PAYLOAD_SIZE) {
                    capacity = PayloadCodec.MAX_PAYLOAD_SIZE;
                    break;
                }
                capacity = next;
            }
            if (capacity < required) {
                throw new CacheException("Standalone data exceeds the maximum payload size");
            }
            buffer = Arrays.copyOf(buffer, capacity);
        }

        byte[] toByteArray() {
            return Arrays.copyOf(buffer, size);
        }
    }

}

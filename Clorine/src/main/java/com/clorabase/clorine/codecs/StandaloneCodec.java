package com.clorabase.clorine.codecs;

import com.clorabase.clorine.CacheException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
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
        if (values == null) {
            throw new CacheException("Standalone map must not be null");
        }
        try {
            BoundedByteArrayOutputStream bytes = new BoundedByteArrayOutputStream();
            DataOutputStream output = new DataOutputStream(bytes);
            writeMap(output, values, 0);
            output.flush();
            byte[] encoded = bytes.toByteArray();
            if (encoded.length > PayloadCodec.MAX_PAYLOAD_SIZE) {
                throw new CacheException("Standalone data exceeds the maximum payload size");
            }
            return encoded;
        } catch (IOException e) {
            throw new CacheException("Unable to encode standalone data", e);
        }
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
        try {
            BoundedByteArrayOutputStream bytes = new BoundedByteArrayOutputStream();
            DataOutputStream output = new DataOutputStream(bytes);
            writeValue(output, value, 0);
            output.flush();
            DataInputStream input = new DataInputStream(bytes.inputStream());
            Object copy = readValue(input, 0);
            if (input.read() != -1) {
                throw new CacheException("Invalid standalone value encoding");
            }
            return copy;
        } catch (IOException e) {
            throw new CacheException("Unable to copy standalone value", e);
        }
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

    private static void writeMap(DataOutputStream output, Map<?, ?> values, int depth)
            throws IOException {
        checkDepth(depth);
        if (values.size() > MAX_ENTRIES) {
            throw new CacheException("A map may contain at most " + MAX_ENTRIES + " entries");
        }
        List<String> keys = new ArrayList<String>(values.size());
        for (Object key : values.keySet()) {
            if (!(key instanceof String)) {
                throw new CacheException("Map keys must be non-null strings");
            }
            String stringKey = (String) key;
            Utf8Codec.validateCacheKey(stringKey);
            keys.add(stringKey);
        }
        Collections.sort(keys);
        output.writeInt(keys.size());
        for (String key : keys) {
            writeString(output, key);
            writeValue(output, values.get(key), depth + 1);
        }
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

    private static void writeValue(DataOutputStream output, Object value, int depth)
            throws IOException {
        checkDepth(depth);
        if (value == null) {
            output.writeByte(NULL);
        } else if (value instanceof String) {
            output.writeByte(STRING);
            writeString(output, (String) value);
        } else if (value instanceof Boolean) {
            output.writeByte(BOOLEAN);
            output.writeByte((Boolean) value ? 1 : 0);
        } else if (value instanceof Integer) {
            output.writeByte(INTEGER);
            output.writeInt((Integer) value);
        } else if (value instanceof Long) {
            output.writeByte(LONG);
            output.writeLong((Long) value);
        } else if (value instanceof Float) {
            output.writeByte(FLOAT);
            output.writeInt(Float.floatToRawIntBits((Float) value));
        } else if (value instanceof Double) {
            output.writeByte(DOUBLE);
            output.writeLong(Double.doubleToRawLongBits((Double) value));
        } else if (value instanceof Short) {
            output.writeByte(SHORT);
            output.writeShort((Short) value);
        } else if (value instanceof Byte) {
            output.writeByte(BYTE);
            output.writeByte((Byte) value);
        } else if (value instanceof Character) {
            output.writeByte(CHARACTER);
            output.writeChar((Character) value);
        } else if (value instanceof byte[]) {
            byte[] values = (byte[]) value;
            checkArrayLength(values.length);
            output.writeByte(BYTE_ARRAY);
            output.writeInt(values.length);
            output.write(values);
        } else if (value instanceof boolean[]) {
            boolean[] values = (boolean[]) value;
            checkArrayLength(values.length);
            output.writeByte(BOOLEAN_ARRAY);
            output.writeInt(values.length);
            for (boolean element : values) output.writeByte(element ? 1 : 0);
        } else if (value instanceof int[]) {
            int[] values = (int[]) value;
            checkArrayLength(values.length);
            output.writeByte(INT_ARRAY);
            output.writeInt(values.length);
            for (int element : values) output.writeInt(element);
        } else if (value instanceof long[]) {
            long[] values = (long[]) value;
            checkArrayLength(values.length);
            output.writeByte(LONG_ARRAY);
            output.writeInt(values.length);
            for (long element : values) output.writeLong(element);
        } else if (value instanceof float[]) {
            float[] values = (float[]) value;
            checkArrayLength(values.length);
            output.writeByte(FLOAT_ARRAY);
            output.writeInt(values.length);
            for (float element : values) output.writeInt(Float.floatToRawIntBits(element));
        } else if (value instanceof String[]) {
            String[] values = (String[]) value;
            checkArrayLength(values.length);
            output.writeByte(STRING_ARRAY);
            output.writeInt(values.length);
            for (String element : values) {
                if (element == null) {
                    output.writeInt(-1);
                } else {
                    writeString(output, element);
                }
            }
        } else if (value instanceof Map<?, ?>) {
            output.writeByte(MAP);
            writeMap(output, (Map<?, ?>) value, depth + 1);
        } else {
            throw new CacheException("Unsupported standalone value type: " + value.getClass().getName());
        }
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

    private static void writeString(DataOutputStream output, String value) throws IOException {
        byte[] encoded = encodeUtf8(value);
        if (encoded.length > MAX_STRING_BYTES) {
            throw new CacheException("Standalone string exceeds the maximum encoded size");
        }
        output.writeInt(encoded.length);
        output.write(encoded);
    }

    private static String readString(DataInputStream input, boolean nullable) throws IOException {
        int length = input.readInt();
        if (nullable && length == -1) return null;
        if (length < 0 || length > MAX_STRING_BYTES || length > input.available()) {
            throw new CacheException("Invalid standalone string length");
        }
        byte[] encoded = new byte[length];
        input.readFully(encoded);
        try {
            return Utf8Codec.decodeStrict(encoded, 0, encoded.length);
        } catch (CharacterCodingException e) {
            throw new CacheException("Standalone string contains invalid UTF-8", e);
        }
    }

    private static byte[] encodeUtf8(String value) {
        try {
            ByteBuffer buffer = StandardCharsets.UTF_8.newEncoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .encode(CharBuffer.wrap(value));
            byte[] encoded = new byte[buffer.remaining()];
            buffer.get(encoded);
            return encoded;
        } catch (CharacterCodingException e) {
            throw new CacheException("Standalone string contains invalid Unicode", e);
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

    /** Prevents temporary standalone encodings from exceeding the format payload limit. */
    private static final class BoundedByteArrayOutputStream extends ByteArrayOutputStream {
        @Override
        public synchronized void write(int value) {
            ensureWithinLimit(1);
            super.write(value);
        }

        @Override
        public synchronized void write(byte[] values, int offset, int length) {
            ensureWithinLimit(length);
            super.write(values, offset, length);
        }

        ByteArrayInputStream inputStream() {
            return new ByteArrayInputStream(buf, 0, count);
        }

        private void ensureWithinLimit(int additionalBytes) {
            if (additionalBytes < 0
                    || (long) count + additionalBytes > PayloadCodec.MAX_PAYLOAD_SIZE) {
                throw new CacheException("Standalone data exceeds the maximum payload size");
            }
        }
    }
}

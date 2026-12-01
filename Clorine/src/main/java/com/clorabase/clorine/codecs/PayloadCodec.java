package com.clorabase.clorine.codecs;

import com.clorabase.clorine.CacheException;

import java.io.Serial;
import java.lang.reflect.Field;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/** Binary payload codec. Package-private because the format is an implementation detail. */
public final class PayloadCodec {
    public static final int MAX_PAYLOAD_SIZE = 64 * 1024 * 1024;
    static final int MAX_FIELDS = 4096;
    static final int MAX_STRING_BYTES = 16 * 1024 * 1024;

    private static final int TYPE_STRING = 1;
    private static final int TYPE_BOOLEAN = 2;
    private static final int TYPE_INT = 3;
    private static final int TYPE_LONG = 4;
    private static final int TYPE_FLOAT = 5;
    private static final int TYPE_BYTE = 6;
    private static final int TYPE_STRING_ARRAY = 7;
    private static final int TYPE_BOOLEAN_ARRAY = 8;
    private static final int TYPE_INT_ARRAY = 9;
    private static final int TYPE_LONG_ARRAY = 10;
    private static final int TYPE_FLOAT_ARRAY = 11;
    private static final int TYPE_BYTE_ARRAY = 12;
    private static final int INITIAL_ENCODE_BUFFER_BYTES = 4 * 1024;
    private static final int MAX_REUSABLE_BUFFER_BYTES = 64 * 1024;
    private static final int UTF8_ENCODE_CHUNK_CHARS = 256;
    // The disk worker returns transferred buffers to this shared pool for producer reuse.
    // A byte budget bounds retained memory regardless of buffer-size distribution.
    private static final int MAX_POOLED_ENCODE_BYTES = 256 * 1024;
    private static final ConcurrentLinkedQueue<byte[]> ENCODE_BUFFER_POOL =
            new ConcurrentLinkedQueue<>();
    private static final AtomicInteger POOLED_ENCODE_BYTES = new AtomicInteger();

    private static byte[] borrowEncodeBuffer() {
        byte[] pooled = ENCODE_BUFFER_POOL.poll();
        if (pooled != null) {
            POOLED_ENCODE_BYTES.addAndGet(-pooled.length);
            return pooled;
        }
        return new byte[INITIAL_ENCODE_BUFFER_BYTES];
    }

    private static void recycleEncodeBuffer(byte[] buffer) {
        if (buffer == null || buffer.length < INITIAL_ENCODE_BUFFER_BYTES
                || buffer.length > MAX_REUSABLE_BUFFER_BYTES) {
            return;
        }
        int length = buffer.length;
        if (POOLED_ENCODE_BYTES.addAndGet(length) <= MAX_POOLED_ENCODE_BYTES) {
            try {
                ENCODE_BUFFER_POOL.offer(buffer);
            } catch (OutOfMemoryError failure) {
                // Pooling is opportunistic; do not let queue-node allocation break disk cleanup.
                POOLED_ENCODE_BYTES.addAndGet(-length);
            }
        } else {
            POOLED_ENCODE_BYTES.addAndGet(-length);
        }
    }

    private static final ThreadLocal<byte[]> UTF8_STAGING_BUFFER = ThreadLocal.withInitial(() -> new byte[INITIAL_ENCODE_BUFFER_BYTES]);


    private PayloadCodec() {
    }

    /**
     * Encodes a persistent field name once when its model metadata is initialized.
     * The returned bytes are immutable by convention and owned by ModelMetadata.
     */
    static byte[] encodeFieldName(String name) {
        if (name == null || name.isEmpty()) {
            throw new CacheException("Model field names must not be empty");
        }
        int byteLength = measureUtf8Bytes(name, MAX_PAYLOAD_SIZE, "field name");
        byte[] encoded = new byte[byteLength];
        int end = Utf8Codec.encodeTo(name, encoded, 0);
        if (end != byteLength) {
            throw new CacheException("Unable to encode model field name: " + name);
        }
        return encoded;
    }

    /** Returns the wire type associated with a supported model field declaration. */
    static int fieldTypeTag(Class<?> type) {
        if (type == String.class) {
            return TYPE_STRING;
        }
        if (type == boolean.class || type == Boolean.class) {
            return TYPE_BOOLEAN;
        }
        if (type == int.class || type == Integer.class) {
            return TYPE_INT;
        }
        if (type == long.class || type == Long.class) {
            return TYPE_LONG;
        }
        if (type == float.class || type == Float.class) {
            return TYPE_FLOAT;
        }
        if (type == byte.class || type == Byte.class) {
            return TYPE_BYTE;
        }
        if (type == String[].class) {
            return TYPE_STRING_ARRAY;
        }
        if (type == boolean[].class) {
            return TYPE_BOOLEAN_ARRAY;
        }
        if (type == int[].class) {
            return TYPE_INT_ARRAY;
        }
        if (type == long[].class) {
            return TYPE_LONG_ARRAY;
        }
        if (type == float[].class) {
            return TYPE_FLOAT_ARRAY;
        }
        if (type == byte[].class) {
            return TYPE_BYTE_ARRAY;
        }
        throw new CacheException("Unsupported model field type: " + type.getName());
    }

    /** Returns the fixed wire size for a primitive field, including its type tag. */
    static int primitiveFieldEncodedSize(int typeTag) {
        return switch (typeTag) {
            case TYPE_BOOLEAN, TYPE_BYTE -> 2;
            case TYPE_INT, TYPE_FLOAT -> 5;
            case TYPE_LONG -> 9;
            default -> throw new CacheException("Unsupported primitive model field type tag: "
                    + typeTag);
        };
    }

    /** Encodes a POJO and transfers the writer buffer to the caller without copying it. */
    public static EncodedPayload encodeOwned(Object model, ModelFactory.ModelMetadata metadata) {
        if (model == null || metadata == null) {
            throw new CacheException("Model and model metadata must not be null");
        }
        Field[] fields = metadata.fields;
        byte[][] fieldNameBytes = metadata.fieldNameBytes;
        byte[] fieldTypes = metadata.fieldTypes;
        boolean[] fieldIsPrimitive = metadata.fieldIsPrimitive;
        if (fields.length > MAX_FIELDS) {
            throw new CacheException("A model may contain at most " + MAX_FIELDS + " fields");
        }

        Writer writer = new Writer();
        boolean transferred = false;
        try {
            writer.writeUVarInt(fields.length);
            for (int i = 0; i < fields.length; i++) {
                Field field = fields[i];
                writer.writeLengthPrefixedBytes(fieldNameBytes[i]);
                if (fieldIsPrimitive[i]) {
                    writePrimitiveField(writer, model, field, fieldTypes[i] & 0xFF);
                    continue;
                }

                Object value = readField(model, field);
                if (value == null) {
                    throw new CacheException("Null values are not supported (field: "
                            + field.getName() + ")");
                }
                writeValue(writer, value);
            }
            EncodedPayload encoded = writer.transferBuffer();
            transferred = true;
            return encoded;
        } finally {
            if (!transferred) {
                writer.discard();
            }
        }
    }

    /**
     * A payload buffer whose ownership moves from the encoding thread to the disk worker.
     * It exposes only the written slice; release is idempotent and returns bounded buffers
     * to the shared pool. Payloads larger than the retention limit are left for garbage collection.
     */
    public static final class EncodedPayload {
        private byte[] data;
        public final int length;

        public EncodedPayload(byte[] data, int length) {
            this.data = data;
            this.length = length;
        }

        public byte[] data() {
            if (data == null) {
                throw new IllegalStateException("Encoded payload has already been released");
            }
            return data;
        }

        public synchronized void release() {
            byte[] released = data;
            if (released == null) {
                return;
            }
            data = null;
            recycleEncodeBuffer(released);
        }
    }

    /** Measures the encoded size without allocating an intermediate field map or payload. */
    public static int measureEncodedSize(Object model, ModelFactory.ModelMetadata metadata) {
        if (model == null || metadata == null) {
            throw new CacheException("Model and model metadata must not be null");
        }
        Field[] fields = metadata.fields;
        int[] referenceFieldIndices = metadata.referenceFieldIndices;
        byte[] fieldTypes = metadata.fieldTypes;
        if (fields.length > MAX_FIELDS) {
            throw new CacheException("A model may contain at most " + MAX_FIELDS + " fields");
        }

        long total = metadata.fixedBaseEncodedBytes;
        for (int fieldIndex : referenceFieldIndices) {
            Field field = fields[fieldIndex];
            String name = field.getName();
            Object value = readField(model, field);
            if (value == null) {
                throw new CacheException("Null values are not supported (field: "
                        + name + ")");
            }
            total = addPayloadSize(total,
                    measureReferenceValueSize(value, fieldTypes[fieldIndex] & 0xFF));
        }
        return (int) total;
    }

    /** Writes primitive fields through typed reflection accessors, without boxing. */
    private static void writePrimitiveField(Writer writer, Object model, Field field,
                                            int typeTag) {
        try {
            writer.writeByte(typeTag);
            switch (typeTag) {
                case TYPE_BOOLEAN:
                    writer.writeByte(field.getBoolean(model) ? 1 : 0);
                    return;
                case TYPE_INT:
                    writer.writeIntLE(field.getInt(model));
                    return;
                case TYPE_LONG:
                    writer.writeLongLE(field.getLong(model));
                    return;
                case TYPE_FLOAT:
                    writer.writeIntLE(Float.floatToRawIntBits(field.getFloat(model)));
                    return;
                case TYPE_BYTE:
                    writer.writeByte(field.getByte(model) & 0xFF);
                    return;
                default:
                    throw new CacheException("Unsupported primitive model field type tag: "
                            + typeTag);
            }
        } catch (IllegalAccessException | IllegalArgumentException e) {
            throw new CacheException("Unable to read model field: " + field.getName(), e);
        }
    }

    private static Object readField(Object model, Field field) {
        try {
            return field.get(model);
        } catch (IllegalAccessException | IllegalArgumentException e) {
            throw new CacheException("Unable to read model field: " + field.getName(), e);
        }
    }

    private static long measureReferenceValueSize(Object value, int typeTag) {
        switch (typeTag) {
            case TYPE_STRING: {
                int bytes = measureUtf8Bytes((String) value, MAX_STRING_BYTES, "string value");
                return 1L + uvarintSize(bytes) + bytes;
            }
            case TYPE_BOOLEAN:
            case TYPE_BYTE:
                return 2L;
            case TYPE_INT:
            case TYPE_FLOAT:
                return 5L;
            case TYPE_LONG:
                return 9L;
            case TYPE_STRING_ARRAY: {
                String[] values = (String[]) value;
                long size = 1L + uvarintSize(values.length);
                for (String item : values) {
                    if (item == null) {
                        throw new CacheException("Null String[] elements are not supported");
                    }
                    int bytes = measureUtf8Bytes(item, MAX_STRING_BYTES, "string value");
                    size = addPayloadSize(size, uvarintSize(bytes) + (long) bytes);
                }
                return size;
            }
            case TYPE_BOOLEAN_ARRAY: {
                int length = ((boolean[]) value).length;
                return 1L + uvarintSize(length) + (long) length;
            }
            case TYPE_BYTE_ARRAY: {
                int length = ((byte[]) value).length;
                return 1L + uvarintSize(length) + (long) length;
            }
            case TYPE_INT_ARRAY: {
                int length = ((int[]) value).length;
                return 1L + uvarintSize(length) + (long) length * 4L;
            }
            case TYPE_FLOAT_ARRAY: {
                int length = ((float[]) value).length;
                return 1L + uvarintSize(length) + (long) length * 4L;
            }
            case TYPE_LONG_ARRAY: {
                int length = ((long[]) value).length;
                return 1L + uvarintSize(length) + (long) length * 8L;
            }
            default:
                throw new CacheException("Unsupported field type tag: " + typeTag);
        }
    }

    static int uvarintSize(int value) {
        if ((value & ~0x7F) == 0) {
            return 1;
        }
        if ((value & ~0x3FFF) == 0) {
            return 2;
        }
        if ((value & ~0x1FFFFF) == 0) {
            return 3;
        }
        if ((value & ~0x0FFFFFFF) == 0) {
            return 4;
        }
        return 5;
    }

    private static long addPayloadSize(long current, long additional) {
        if (additional < 0L || current > MAX_PAYLOAD_SIZE - additional) {
            throw new CacheException("Serialized payload exceeds " + MAX_PAYLOAD_SIZE + " bytes");
        }
        return current + additional;
    }

    private static int measureUtf8Bytes(String value, int maxBytes, String description) {
        int charLength = value.length();
        int i = 0;
        for (; i < charLength; i++) {
            if (value.charAt(i) > 0x7F) {
                break;
            }
        }
        if (i == charLength) {
            if (charLength > maxBytes) {
                throw new CacheException("String values must not exceed " + maxBytes
                        + " UTF-8 bytes");
            }
            return charLength;
        }

        long utf8Length = i;
        for (; i < charLength; i++) {
            char c = value.charAt(i);
            if (c <= 0x7F) {
                utf8Length++;
            } else if (c <= 0x7FF) {
                utf8Length += 2;
            } else if (Character.isHighSurrogate(c)) {
                if (i + 1 >= charLength || !Character.isLowSurrogate(value.charAt(i + 1))) {
                    throw new CacheException("Invalid UTF-16 content in " + description);
                }
                i++;
                utf8Length += 4;
            } else if (Character.isLowSurrogate(c)) {
                throw new CacheException("Invalid UTF-16 content in " + description);
            } else {
                utf8Length += 3;
            }
            if (utf8Length > maxBytes) {
                throw new CacheException("String values must not exceed " + maxBytes
                        + " UTF-8 bytes");
            }
        }
        return (int) utf8Length;
    }

    /** Decodes directly into a newly-created POJO; unknown fields are safely ignored. */
    public static void decodeInto(byte[] data, int offset, int length, Object model,
                           ModelFactory.ModelMetadata metadata)
            throws PayloadFormatException {
        if (data == null || offset < 0 || length < 0 || length > MAX_PAYLOAD_SIZE
                || offset > data.length - length || model == null || metadata == null) {
            throw new PayloadFormatException("Invalid payload size or model target");
        }
        Cursor cursor = new Cursor(data, offset, length);
        int fieldCount = cursor.readUVarInt();
        if (fieldCount > MAX_FIELDS) {
            throw new PayloadFormatException("Field count exceeds the configured maximum");
        }
        if (fieldCount > cursor.remaining() / 3) {
            throw new PayloadFormatException("Field count cannot fit in the remaining payload");
        }

        Field[] fields = metadata.fields;
        byte[][] fieldNameBytes = metadata.fieldNameBytes;
        long seenKnownMask = 0L;
        boolean[] seenKnownFields = null;
        Set<String> seenUnknownNames = null;
        int expectedIndex = 0;
        for (int i = 0; i < fieldCount; i++) {
            int nameLength = cursor.readUVarInt();
            if (nameLength <= 0 || nameLength > cursor.remaining()) {
                throw new PayloadFormatException("Invalid field-name length");
            }
            final String name;
            final int fieldIndex;
            if (expectedIndex < fieldNameBytes.length
                    && cursor.matchesBytes(fieldNameBytes[expectedIndex], nameLength)) {
                fieldIndex = expectedIndex;
                name = fields[fieldIndex].getName();
                cursor.skip(nameLength);
                expectedIndex = fieldIndex + 1;
            } else {
                name = cursor.readUtf8(nameLength, -1, "field name");
                if (name.isEmpty()) {
                    throw new PayloadFormatException("Field names must not be empty");
                }
                fieldIndex = metadata.fieldIndex(name);
                // Do not move the expected position backwards for reordered fields. This
                // allows an ordered suffix to return to the allocation-free byte match.
                if (fieldIndex >= expectedIndex) {
                    expectedIndex = fieldIndex + 1;
                }
            }
            if (fieldIndex < 0) {
                if (seenUnknownNames == null) {
                    seenUnknownNames = new HashSet<>();
                }
                if (!seenUnknownNames.add(name)) {
                    throw new PayloadFormatException("Duplicate field name");
                }
            } else if (fields.length <= 64) {
                long bit = 1L << fieldIndex;
                if ((seenKnownMask & bit) != 0L) {
                    throw new PayloadFormatException("Duplicate field name");
                }
                seenKnownMask |= bit;
            } else {
                if (seenKnownFields == null) {
                    seenKnownFields = new boolean[metadata.fields.length];
                }
                if (seenKnownFields[fieldIndex]) {
                    throw new PayloadFormatException("Duplicate field name");
                }
                seenKnownFields[fieldIndex] = true;
            }

            int valueType = cursor.readUnsignedByte();
            if (fieldIndex < 0) {
                // Unknown fields are still fully parsed so malformed payloads are rejected.
                readValue(cursor, valueType);
                continue;
            }
            Field field = fields[fieldIndex];
            if (metadata.fieldIsPrimitive[fieldIndex]
                    && valueType == (metadata.fieldTypes[fieldIndex] & 0xFF)) {
                readAndSetPrimitiveField(cursor, valueType, model, field, name);
                continue;
            }

            // Wrapper fields and mismatched legacy types retain the validated generic path.
            Object value = readValue(cursor, valueType);
            if (!isCompatibleFieldType(field.getType(), value)) {
                throw new CacheException("Cached value is incompatible with model field: "
                        + name);
            }
            try {
                field.set(model, value);
            } catch (IllegalAccessException e) {
                throw new CacheException("Unable to write model field: " + name, e);
            } catch (IllegalArgumentException e) {
                throw new CacheException("Cached value is incompatible with model field: "
                        + name, e);
            }
        }
        if (cursor.remaining() != 0) {
            throw new PayloadFormatException("Trailing bytes in payload");
        }
    }

    /** Decodes primitive scalars directly into their fields without creating wrapper objects. */
    private static void readAndSetPrimitiveField(Cursor cursor, int valueType,
                                                  Object model, Field field, String name)
            throws PayloadFormatException {
        try {
            switch (valueType) {
                case TYPE_BOOLEAN: {
                    int value = cursor.readUnsignedByte();
                    if (value != 0 && value != 1) {
                        throw new PayloadFormatException("Invalid Boolean value");
                    }
                    field.setBoolean(model, value == 1);
                    return;
                }
                case TYPE_INT:
                    field.setInt(model, cursor.readIntLE());
                    return;
                case TYPE_LONG:
                    field.setLong(model, cursor.readLongLE());
                    return;
                case TYPE_FLOAT:
                    field.setFloat(model, Float.intBitsToFloat(cursor.readIntLE()));
                    return;
                case TYPE_BYTE:
                    field.setByte(model, (byte) cursor.readUnsignedByte());
                    return;
                default:
                    throw new PayloadFormatException("Unsupported primitive field type tag");
            }
        } catch (IllegalAccessException e) {
            throw new CacheException("Unable to write model field: " + name, e);
        } catch (IllegalArgumentException e) {
            throw new CacheException("Cached value is incompatible with model field: "
                    + name, e);
        }
    }

    private static boolean isCompatibleFieldType(Class<?> fieldType, Object value) {
        return (fieldType == String.class && value instanceof String)
                || ((fieldType == boolean.class || fieldType == Boolean.class)
                        && value instanceof Boolean)
                || ((fieldType == int.class || fieldType == Integer.class)
                        && value instanceof Integer)
                || ((fieldType == long.class || fieldType == Long.class)
                        && value instanceof Long)
                || ((fieldType == float.class || fieldType == Float.class)
                        && value instanceof Float)
                || ((fieldType == byte.class || fieldType == Byte.class)
                        && value instanceof Byte)
                || (fieldType == String[].class && value instanceof String[])
                || (fieldType == boolean[].class && value instanceof boolean[])
                || (fieldType == int[].class && value instanceof int[])
                || (fieldType == long[].class && value instanceof long[])
                || (fieldType == float[].class && value instanceof float[])
                || (fieldType == byte[].class && value instanceof byte[]);
    }

    private static void writeValue(Writer writer, Object value) {
        switch (value) {
            case String s -> {
                writer.writeByte(TYPE_STRING);
                writer.writeLengthPrefixedUtf8(s);
            }
            case Boolean b -> {
                writer.writeByte(TYPE_BOOLEAN);
                writer.writeByte(b ? 1 : 0);
            }
            case Integer i -> {
                writer.writeByte(TYPE_INT);
                writer.writeIntLE(i);
            }
            case Long l -> {
                writer.writeByte(TYPE_LONG);
                writer.writeLongLE(l);
            }
            case Float v -> {
                writer.writeByte(TYPE_FLOAT);
                writer.writeIntLE(Float.floatToRawIntBits(v));
            }
            case Byte b -> {
                writer.writeByte(TYPE_BYTE);
                writer.writeByte(b & 0xFF);
            }
            case String[] values -> {
                writer.writeByte(TYPE_STRING_ARRAY);
                writer.writeUVarInt(values.length);
                for (String item : values) {
                    if (item == null) {
                        throw new CacheException("Null String[] elements are not supported");
                    }
                    writer.writeLengthPrefixedUtf8(item);
                }
            }
            case boolean[] values -> {
                writer.writeByte(TYPE_BOOLEAN_ARRAY);
                writer.writeUVarInt(values.length);
                writer.writeBooleanArray(values);
            }
            case int[] values -> {
                writer.writeByte(TYPE_INT_ARRAY);
                writer.writeUVarInt(values.length);
                writer.writeIntArray(values);
            }
            case long[] values -> {
                writer.writeByte(TYPE_LONG_ARRAY);
                writer.writeUVarInt(values.length);
                writer.writeLongArray(values);
            }
            case float[] values -> {
                writer.writeByte(TYPE_FLOAT_ARRAY);
                writer.writeUVarInt(values.length);
                writer.writeFloatArray(values);
            }
            case byte[] values -> {
                writer.writeByte(TYPE_BYTE_ARRAY);
                writer.writeUVarInt(values.length);
                writer.writeBytes(values);
            }
            default ->
                    throw new CacheException("Unsupported field value type: " + value.getClass().getName());
        }
    }

    private static void putIntLE(byte[] buffer, int offset, int value) {
        buffer[offset] = (byte) value;
        buffer[offset + 1] = (byte) (value >>> 8);
        buffer[offset + 2] = (byte) (value >>> 16);
        buffer[offset + 3] = (byte) (value >>> 24);
    }

    private static Object readValue(Cursor cursor, int type) throws PayloadFormatException {
        switch (type) {
            case TYPE_STRING:
                return cursor.readString();
            case TYPE_BOOLEAN: {
                int value = cursor.readUnsignedByte();
                if (value != 0 && value != 1) {
                    throw new PayloadFormatException("Invalid Boolean value");
                }
                return value == 1;
            }
            case TYPE_INT:
                return cursor.readIntLE();
            case TYPE_LONG:
                return cursor.readLongLE();
            case TYPE_FLOAT:
                return Float.intBitsToFloat(cursor.readIntLE());
            case TYPE_BYTE:
                return (byte) cursor.readUnsignedByte();
            case TYPE_STRING_ARRAY: {
                int count = cursor.readUVarInt();
                if (count > cursor.remaining()) {
                    throw new PayloadFormatException("String array count exceeds remaining payload");
                }
                String[] values = new String[count];
                for (int i = 0; i < count; i++) {
                    values[i] = cursor.readString();
                }
                return values;
            }
            case TYPE_BOOLEAN_ARRAY: {
                int count = cursor.readUVarInt();
                cursor.requireCountFits(count, 1, "Boolean array");
                boolean[] values = new boolean[count];
                for (int i = 0; i < count; i++) {
                    int value = cursor.readUnsignedByte();
                    if (value != 0 && value != 1) {
                        throw new PayloadFormatException("Invalid Boolean array element");
                    }
                    values[i] = value == 1;
                }
                return values;
            }
            case TYPE_INT_ARRAY: {
                int count = cursor.readUVarInt();
                cursor.requireCountFits(count, 4, "Integer array");
                int[] values = new int[count];
                for (int i = 0; i < count; i++) {
                    values[i] = cursor.readIntLE();
                }
                return values;
            }
            case TYPE_LONG_ARRAY: {
                int count = cursor.readUVarInt();
                cursor.requireCountFits(count, 8, "Long array");
                long[] values = new long[count];
                for (int i = 0; i < count; i++) {
                    values[i] = cursor.readLongLE();
                }
                return values;
            }
            case TYPE_FLOAT_ARRAY: {
                int count = cursor.readUVarInt();
                cursor.requireCountFits(count, 4, "Float array");
                float[] values = new float[count];
                for (int i = 0; i < count; i++) {
                    values[i] = Float.intBitsToFloat(cursor.readIntLE());
                }
                return values;
            }
            case TYPE_BYTE_ARRAY: {
                int count = cursor.readUVarInt();
                cursor.requireCountFits(count, 1, "Byte array");
                byte[] values = new byte[count];
                cursor.readInto(values);
                return values;
            }
            default:
                throw new PayloadFormatException("Unknown type ID: " + type);
        }
    }

    private static final class Writer {
        // The producer borrows a bounded scratch buffer. Persistent writes detach it for the
        // disk worker, which returns reusable-sized buffers to the shared pool after completion.
        private byte[] buffer = borrowEncodeBuffer();
        private int size;

        private void ensureAdditional(int length) {
            if (length < 0 || (long) size + length > MAX_PAYLOAD_SIZE) {
                throw new CacheException("Serialized payload exceeds " + MAX_PAYLOAD_SIZE + " bytes");
            }
            ensureCapacity(size + length);
        }

        private void ensureCapacity(int required) {
            if (required > buffer.length) {
                int newCapacity = buffer.length;
                while (newCapacity < required) {
                    newCapacity = Math.min(MAX_PAYLOAD_SIZE,
                            newCapacity > MAX_PAYLOAD_SIZE / 2 ? MAX_PAYLOAD_SIZE : newCapacity * 2);
                }
                byte[] previous = buffer;
                buffer = Arrays.copyOf(previous, newCapacity);
                recycleEncodeBuffer(previous);
            }
        }

        private void writeByte(int value) {
            ensureAdditional(1);
            buffer[size++] = (byte) value;
        }

        private void writeBytes(byte[] bytes) {
            ensureAdditional(bytes.length);
            System.arraycopy(bytes, 0, buffer, size, bytes.length);
            size += bytes.length;
        }

        private void writeUVarInt(int value) {
            if (value < 0) {
                throw new CacheException("Unsigned varint cannot encode a negative value");
            }
            int remaining = value;
            while ((remaining & ~0x7F) != 0) {
                writeByte((remaining & 0x7F) | 0x80);
                remaining >>>= 7;
            }
            writeByte(remaining);
        }

        private void writeIntLE(int value) {
            ensureAdditional(4);
            putIntLE(buffer, size, value);
            size += 4;
        }

        private void writeLongLE(long value) {
            ensureAdditional(8);
            for (int shift = 0; shift < 64; shift += 8) {
                buffer[size++] = (byte) (value >>> shift);
            }
        }

        private void writeBooleanArray(boolean[] values) {
            ensureAdditional(values.length);
            for (boolean value : values) {
                buffer[size++] = (byte) (value ? 1 : 0);
            }
        }

        private void writeIntArray(int[] values) {
            long byteLength = (long) values.length * 4L;
            if (byteLength > Integer.MAX_VALUE) {
                throw new CacheException("Serialized payload exceeds " + MAX_PAYLOAD_SIZE + " bytes");
            }
            ensureAdditional((int) byteLength);
            for (int value : values) {
                putIntLE(buffer, size, value);
                size += 4;
            }
        }

        private void writeLongArray(long[] values) {
            long byteLength = (long) values.length * 8L;
            if (byteLength > Integer.MAX_VALUE) {
                throw new CacheException("Serialized payload exceeds " + MAX_PAYLOAD_SIZE + " bytes");
            }
            ensureAdditional((int) byteLength);
            for (long value : values) {
                for (int shift = 0; shift < 64; shift += 8) {
                    buffer[size++] = (byte) (value >>> shift);
                }
            }
        }

        private void writeFloatArray(float[] values) {
            long byteLength = (long) values.length * 4L;
            if (byteLength > Integer.MAX_VALUE) {
                throw new CacheException("Serialized payload exceeds " + MAX_PAYLOAD_SIZE + " bytes");
            }
            ensureAdditional((int) byteLength);
            for (float value : values) {
                putIntLE(buffer, size, Float.floatToRawIntBits(value));
                size += 4;
            }
        }

        /** Writes pre-encoded metadata bytes without rescanning or re-encoding a String. */
        private void writeLengthPrefixedBytes(byte[] value) {
            if (value == null || value.length == 0) {
                throw new CacheException("Encoded field name must not be empty");
            }
            writeUVarInt(value.length);
            ensureAdditional(value.length);
            System.arraycopy(value, 0, buffer, size, value.length);
            size += value.length;
        }

        private void writeLengthPrefixedUtf8(String value) {
            int charLength = value.length();
            if (charLength == 0) {
                writeByte(0);
                return;
            }

            // Fast path: ASCII character count equals UTF-8 byte count.
            if (charLength <= PayloadCodec.MAX_STRING_BYTES) {
                int savedSize = size;
                writeUVarInt(charLength);
                ensureAdditional(charLength);
                byte[] target = buffer;
                int position = size;
                int i = 0;
                for (; i < charLength; i++) {
                    char c = value.charAt(i);
                    if (c > 0x7F) {
                        break;
                    }
                    target[position++] = (byte) c;
                }
                if (i == charLength) {
                    size = position;
                    return;
                }
                // Discard the optimistic prefix and retry with the exact UTF-8 length.
                size = savedSize;
            }

            writeLengthPrefixedUtf8Slow(value);
        }

        /**
         * Encodes non-ASCII UTF-16 content in one pass into a bounded per-thread staging buffer.
         * Once the exact length is known, the length prefix and bytes are appended to the payload
         * writer without compacting or shifting an already-encoded payload region.
         */
        private void writeLengthPrefixedUtf8Slow(String value) {
            byte[] staging = UTF8_STAGING_BUFFER.get();
            int byteLength = 0;
            int charLength = value.length();
            int charOffset = 0;

            while (charOffset < charLength) {
                int chunkEnd = Math.min(charLength, charOffset + UTF8_ENCODE_CHUNK_CHARS);
                if (chunkEnd < charLength && chunkEnd > charOffset
                        && Character.isHighSurrogate(value.charAt(chunkEnd - 1))
                        && Character.isLowSurrogate(value.charAt(chunkEnd))) {
                    chunkEnd++;
                }
                int chunkCharCount = chunkEnd - charOffset;
                int maxChunkBytes = chunkCharCount * 3;
                int capacityToReserve = Math.min(maxChunkBytes, PayloadCodec.MAX_STRING_BYTES - byteLength);
                staging = ensureUtf8StagingCapacity(staging,
                        byteLength + capacityToReserve);

                int position = byteLength;
                while (charOffset < chunkEnd) {
                    char current = value.charAt(charOffset++);
                    int codePoint;
                    int encodedLength;

                    if (current <= 0x7F) {
                        codePoint = current;
                        encodedLength = 1;
                    } else if (current <= 0x7FF) {
                        codePoint = current;
                        encodedLength = 2;
                    } else if (Character.isHighSurrogate(current)) {
                        if (charOffset >= charLength
                                || !Character.isLowSurrogate(value.charAt(charOffset))) {
                            throw new CacheException("Invalid UTF-16 content in " + "string value");
                        }
                        codePoint = Character.toCodePoint(current, value.charAt(charOffset++));
                        encodedLength = 4;
                    } else if (Character.isLowSurrogate(current)) {
                        throw new CacheException("Invalid UTF-16 content in " + "string value");
                    } else {
                        codePoint = current;
                        encodedLength = 3;
                    }

                    if (byteLength > PayloadCodec.MAX_STRING_BYTES - encodedLength) {
                        throw new CacheException("String values must not exceed " + PayloadCodec.MAX_STRING_BYTES
                                + " UTF-8 bytes");
                    }

                    if (encodedLength == 1) {
                        staging[position++] = (byte) codePoint;
                    } else if (encodedLength == 2) {
                        staging[position++] = (byte) (0xC0 | (codePoint >>> 6));
                        staging[position++] = (byte) (0x80 | (codePoint & 0x3F));
                    } else if (encodedLength == 3) {
                        staging[position++] = (byte) (0xE0 | (codePoint >>> 12));
                        staging[position++] = (byte) (0x80 | ((codePoint >>> 6) & 0x3F));
                        staging[position++] = (byte) (0x80 | (codePoint & 0x3F));
                    } else {
                        staging[position++] = (byte) (0xF0 | (codePoint >>> 18));
                        staging[position++] = (byte) (0x80 | ((codePoint >>> 12) & 0x3F));
                        staging[position++] = (byte) (0x80 | ((codePoint >>> 6) & 0x3F));
                        staging[position++] = (byte) (0x80 | (codePoint & 0x3F));
                    }
                    byteLength += encodedLength;
                }
            }

            writeUVarInt(byteLength);
            ensureAdditional(byteLength);
            System.arraycopy(staging, 0, buffer, size, byteLength);
            size += byteLength;
        }

        private static byte[] ensureUtf8StagingCapacity(byte[] current, int required) {
            if (required <= current.length) {
                return current;
            }
            int newCapacity = current.length;
            while (newCapacity < required) {
                newCapacity = Math.min(PayloadCodec.MAX_STRING_BYTES,
                        newCapacity > PayloadCodec.MAX_STRING_BYTES / 2 ? PayloadCodec.MAX_STRING_BYTES : newCapacity * 2);
            }
            byte[] grown = Arrays.copyOf(current, newCapacity);
            if (newCapacity <= MAX_REUSABLE_BUFFER_BYTES) {
                UTF8_STAGING_BUFFER.set(grown);
            }
            return grown;
        }

        /** Detaches the writer buffer so it cannot be overwritten before disk I/O. */
        private EncodedPayload transferBuffer() {
            EncodedPayload encoded = new EncodedPayload(buffer, size);
            buffer = null;
            size = 0;
            return encoded;
        }

        /** Returns an untransferred buffer after a failed encode. */
        private void discard() {
            byte[] discarded = buffer;
            buffer = null;
            size = 0;
            recycleEncodeBuffer(discarded);
        }
    }

    /** Invalid binary payload structure or unsupported encoded values. */
    public static final class PayloadFormatException extends Exception {
        @Serial
        private static final long serialVersionUID = 1L;

        public PayloadFormatException(String message) {
            super(message);
        }

        public PayloadFormatException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private static final class Cursor {
        private final byte[] data;
        private final int limit;
        private int position;

        private Cursor(byte[] data, int offset, int length) {
            this.data = data;
            this.position = offset;
            this.limit = offset + length;
        }

        private int remaining() {
            return limit - position;
        }

        private boolean matchesBytes(byte[] expected, int length) {
            if (expected == null || length != expected.length || length > remaining()) {
                return false;
            }
            for (int i = 0; i < length; i++) {
                if (data[position + i] != expected[i]) {
                    return false;
                }
            }
            return true;
        }

        private void skip(int length) throws PayloadFormatException {
            require(length);
            position += length;
        }

        private int readUnsignedByte() throws PayloadFormatException {
            require(1);
            return data[position++] & 0xFF;
        }

        private int readUVarInt() throws PayloadFormatException {
            long value = 0L;
            int count = 0;
            int current;
            do {
                if (count == 5) {
                    throw new PayloadFormatException("Unsigned varint exceeds five bytes");
                }
                current = readUnsignedByte();
                count++;
                value |= (long) (current & 0x7F) << (7 * (count - 1));
                if (count == 5 && (current & 0xF8) != 0) {
                    throw new PayloadFormatException("Unsigned varint overflows a 32-bit value");
                }
            } while ((current & 0x80) != 0);

            if (value > Integer.MAX_VALUE) {
                throw new PayloadFormatException("Unsigned varint exceeds supported signed range");
            }
            if (count > 1) {
                long minimumForLength = 1L << (7 * (count - 1));
                if (value < minimumForLength) {
                    throw new PayloadFormatException("Overlong unsigned varint");
                }
            }
            return (int) value;
        }

        private int readIntLE() throws PayloadFormatException {
            require(4);
            int value = (data[position] & 0xFF)
                    | ((data[position + 1] & 0xFF) << 8)
                    | ((data[position + 2] & 0xFF) << 16)
                    | ((data[position + 3] & 0xFF) << 24);
            position += 4;
            return value;
        }

        private long readLongLE() throws PayloadFormatException {
            require(8);
            long value = 0L;
            for (int i = 0; i < 8; i++) {
                value |= ((long) (data[position + i] & 0xFF)) << (8 * i);
            }
            position += 8;
            return value;
        }

        private String readString() throws PayloadFormatException {
            int length = readUVarInt();
            return readUtf8(length, MAX_STRING_BYTES, "string value");
        }

        private String readUtf8(int length, int maxLength, String description)
                throws PayloadFormatException {
            if (length < 0 || (maxLength >= 0 && length > maxLength) || length > remaining()) {
                throw new PayloadFormatException("Invalid " + description + " length");
            }
            if (length == 0) {
                return "";
            }
            // ASCII bytes are always valid UTF-8. ISO-8859-1 maps each verified 7-bit
            // byte directly to the same code point without a second ASCII scan.
            if (Utf8Codec.isAsciiBytes(data, position, length)) {
                String value = new String(data, position, length, StandardCharsets.ISO_8859_1);
                position += length;
                return value;
            }
            try {
                String value = Utf8Codec.decodeStrict(data, position, length);
                position += length;
                return value;
            } catch (CharacterCodingException e) {
                throw new PayloadFormatException("Invalid UTF-8 in " + description, e);
            }
        }

        private void requireCountFits(int count, int bytesPerElement, String description)
                throws PayloadFormatException {
            if (count < 0 || (long) count * bytesPerElement > remaining()) {
                throw new PayloadFormatException(description + " count exceeds remaining payload");
            }
        }

        private void readInto(byte[] destination) throws PayloadFormatException {
            require(destination.length);
            System.arraycopy(data, position, destination, 0, destination.length);
            position += destination.length;
        }

        private void require(int count) throws PayloadFormatException {
            if (count < 0 || count > remaining()) {
                throw new PayloadFormatException("Truncated payload");
            }
        }
    }
}

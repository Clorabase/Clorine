package com.clorabase.clorine.codecs;

import com.clorabase.clorine.CacheException;

import java.io.EOFException;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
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
    /** Minimum snapshot size for retaining top-level value offsets for in-place updates. */
    public static final int INDEXED_SNAPSHOT_MIN_BYTES = 1024 * 1024;
    private static final int MAX_DEPTH = 32;
    private static final int UTF8_ENCODE_CHUNK_CHARS = 128;
    private static final int MAX_ARRAY_LENGTH = 1_048_576;
    private static final VarHandle INT_ARRAY_BE = MethodHandles.byteArrayViewVarHandle(
            int[].class, ByteOrder.BIG_ENDIAN);
    private static final VarHandle LONG_ARRAY_BE = MethodHandles.byteArrayViewVarHandle(
            long[].class, ByteOrder.BIG_ENDIAN);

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

    /** Read-only snapshot view that can stream resolved entries without materializing a merged map. */
    public interface SnapshotMapView extends Map<String, Object> {
        void writeEntriesTo(SnapshotEntryConsumer consumer);
    }

    @FunctionalInterface
    public interface SnapshotEntryConsumer {
        void accept(String key, Object value);
    }

    private StandaloneCodec() {
    }

    /** Encodes the complete standalone key/value namespace. */
    public static byte[] encodeMap(Map<String, ?> values) {
        return encodeSnapshot(values, false, 256, false).payload;
    }

    /** Encodes a validated namespace into a buffer sized to its previously measured length. */
    public static byte[] encodeMap(Map<String, ?> values, int expectedPayloadLength) {
        return encodeSnapshot(values, false, expectedPayloadLength, true).payload;
    }

    /** Encodes a namespace and captures top-level value byte ranges during the same pass. */
    public static EncodedSnapshot encodeIndexedMap(Map<String, ?> values) {
        return encodeSnapshot(values, true, 256, false);
    }

    /** Encodes a namespace into an exact-sized buffer and captures top-level value offsets. */
    public static EncodedSnapshot encodeIndexedMap(Map<String, ?> values, int expectedPayloadLength) {
        return encodeSnapshot(values, true, expectedPayloadLength, true);
    }

    private static EncodedSnapshot encodeSnapshot(Map<String, ?> values, boolean collectRanges,
                                                  int initialCapacity, boolean exactLengthRequired) {
        if (values == null) {
            throw new CacheException("Standalone map must not be null");
        }
        if (values.size() > MAX_ENTRIES) {
            throw new CacheException("A map may contain at most " + MAX_ENTRIES + " entries");
        }
        if (initialCapacity < 4 || initialCapacity > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new CacheException("Invalid standalone payload capacity");
        }
        StandaloneWriter writer = new StandaloneWriter(initialCapacity);
        Map<String, EncodedValueRange> ranges = collectRanges
                ? new LinkedHashMap<String, EncodedValueRange>(capacityFor(values.size()))
                : Collections.<String, EncodedValueRange>emptyMap();
        writer.writeMap(values, 0, collectRanges ? ranges : null);
        if (exactLengthRequired && writer.size() != initialCapacity) {
            throw new CacheException("Standalone payload size changed during encoding");
        }
        return new EncodedSnapshot(writer.toByteArray(), collectRanges
                ? Collections.unmodifiableMap(ranges) : Collections.<String, EncodedValueRange>emptyMap());
    }

    /** Encodes one already-validated standalone value, including its type identifier. */
    public static byte[] encodeValueBytes(Object value) {
        StandaloneWriter writer = new StandaloneWriter(256);
        writer.writeValue(value, 0);
        return writer.toByteArray();
    }

    /** Encodes one value into a buffer sized to its previously measured encoded length. */
    public static byte[] encodeValueBytes(Object value, int expectedLength) {
        if (expectedLength < 1 || expectedLength > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new CacheException("Invalid standalone value capacity");
        }
        StandaloneWriter writer = new StandaloneWriter(expectedLength);
        writer.writeValue(value, 0);
        if (writer.size() != expectedLength) {
            throw new CacheException("Standalone value size changed during encoding");
        }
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
        if (depth == 1 && value instanceof StoredStandaloneMap) {
            return ((StoredStandaloneMap) value).encodedValueSize;
        }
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
        return Utf8Codec.measureUtf8Bytes(
                value,
                MAX_STRING_BYTES,
                "Standalone string contains invalid Unicode",
                "Standalone string exceeds the maximum encoded size");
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
            StandaloneInput input = new StandaloneInput(encoded);
            int count = input.readInt();
            if (count < 0 || count > MAX_ENTRIES) {
                throw new CacheException("Invalid standalone map entry count");
            }
            Map<String, Object> values = new LinkedHashMap<String, Object>(capacityFor(count));
            Map<String, EncodedValueRange> ranges = new LinkedHashMap<String, EncodedValueRange>(capacityFor(count));
            boolean sorted = true;
            String previousKey = null;
            for (int index = 0; index < count; index++) {
                String key = input.readKey();
                // Strictly ascending keys cannot repeat an earlier key, so the common sorted
                // payload skips the duplicate hash lookup; unsorted payloads keep full checks.
                boolean checkDuplicate = !sorted;
                if (previousKey != null) {
                    int ordering = previousKey.compareTo(key);
                    if (ordering == 0) {
                        throw new CacheException("Duplicate standalone map key: " + key);
                    }
                    if (ordering > 0) {
                        sorted = false;
                        checkDuplicate = true;
                    }
                }
                if (checkDuplicate && values.containsKey(key)) {
                    throw new CacheException("Duplicate standalone map key: " + key);
                }
                previousKey = key;
                int start = input.position();
                Object value = readValue(input, 1);
                int end = input.position();
                values.put(key, value);
                ranges.put(key, new EncodedValueRange(start, end - start));
            }
            if (input.hasRemaining()) {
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
            StandaloneInput input = new StandaloneInput(encoded);
            int count = input.readInt();
            if (count < 0 || count > MAX_ENTRIES) {
                throw new CacheException("Invalid standalone map entry count");
            }
            Map<String, EncodedValueRange> ranges = new LinkedHashMap<String, EncodedValueRange>(capacityFor(count));
            boolean sorted = true;
            String previousKey = null;
            for (int i = 0; i < count; i++) {
                String key = input.readKey();
                // Strictly ascending keys cannot repeat an earlier key, so the common sorted
                // payload skips the duplicate hash lookup; unsorted payloads keep full checks.
                boolean checkDuplicate = !sorted;
                if (previousKey != null) {
                    int ordering = previousKey.compareTo(key);
                    if (ordering == 0) {
                        throw new CacheException("Duplicate standalone map key: " + key);
                    }
                    if (ordering > 0) {
                        sorted = false;
                        checkDuplicate = true;
                    }
                }
                if (checkDuplicate && ranges.containsKey(key)) {
                    throw new CacheException("Duplicate standalone map key: " + key);
                }
                previousKey = key;
                int start = input.position();
                skipValue(input, 1);
                int end = input.position();
                if (ranges.put(key, new EncodedValueRange(start, end - start)) != null) {
                    throw new CacheException("Duplicate standalone map key: " + key);
                }
            }
            if (input.hasRemaining()) {
                throw new CacheException("Trailing bytes in standalone payload");
            }
            return Collections.unmodifiableMap(ranges);
        } catch (IOException e) {
            throw new CacheException("Unable to index encoded standalone payload", e);
        }
    }

    private static void skipValue(StandaloneInput input, int depth) throws IOException {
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
                input.skipFully(1L);
                return;
            case INTEGER:
            case FLOAT:
                input.skipFully(4L);
                return;
            case LONG:
            case DOUBLE:
                input.skipFully(8L);
                return;
            case SHORT:
            case CHARACTER:
                input.skipFully(2L);
                return;
            case BYTE_ARRAY:
            case BOOLEAN_ARRAY: {
                int length = readArrayLength(input);
                input.skipFully(length);
                return;
            }
            case INT_ARRAY:
            case FLOAT_ARRAY: {
                int length = readArrayLength(input);
                input.skipFully((long) length * 4L);
                return;
            }
            case LONG_ARRAY: {
                int length = readArrayLength(input);
                input.skipFully((long) length * 8L);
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

    private static void skipMap(StandaloneInput input, int depth) throws IOException {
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

    private static void skipString(StandaloneInput input, boolean nullable) throws IOException {
        int length = input.readInt();
        if (nullable && length == -1) {
            return;
        }
        if (length < 0 || length > MAX_STRING_BYTES || length > input.remaining()) {
            throw new CacheException("Invalid standalone string length");
        }
        input.skipFully(length);
    }

    /** Decodes and validates the complete standalone key/value namespace. */
    public static Map<String, Object> decodeMap(byte[] encoded) {
        if (encoded == null || encoded.length > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new CacheException("Invalid standalone payload size");
        }
        try {
            StandaloneInput input = new StandaloneInput(encoded);
            Map<String, Object> values = readMap(input, 0);
            if (input.hasRemaining()) {
                throw new CacheException("Trailing bytes in standalone payload");
            }
            return values;
        } catch (IOException e) {
            throw new CacheException("Invalid standalone payload", e);
        }
    }

    /**
     * Internal map representation whose encoded size and key ordering were established when
     * the map was copied or decoded. It is never returned directly by cache getters.
     */
    private static final class StoredStandaloneMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        final int encodedValueSize;
        final boolean keysSorted;

        /** Empty map: encoded size is the 1-byte type tag plus the 4-byte entry count. */
        StoredStandaloneMap() {
            super(1);
            this.encodedValueSize = 5;
            this.keysSorted = true;
        }

        /**
         * Builds a stored map from already sorted key/value arrays collected in one pass over
         * the caller's entry set, so no per-entry hash lookup against the source map is needed.
         */
        StoredStandaloneMap(String[] sortedKeys, Object[] sortedValues, long mapSize,
                            int copyDepth, int measureDepth, CopiedValue result) {
            super(capacityFor(sortedKeys.length));
            long size = mapSize;
            for (int i = 0; i < sortedKeys.length; i++) {
                long childSize = copyAndMeasureValue(sortedValues[i], copyDepth, measureDepth, result);
                size = addMeasuredSize(size, childSize);
                super.put(sortedKeys[i], result.value);
            }
            this.encodedValueSize = (int) addMeasuredSize(1L, size);
            this.keysSorted = true;
        }

        StoredStandaloneMap(StandaloneInput input, int depth, int count) throws IOException {
            super(capacityFor(count));
            long size = Integer.BYTES;
            boolean sorted = true;
            String previousKey = null;
            for (int i = 0; i < count; i++) {
                int keyBytesBefore = input.position();
                String key = input.readKey();
                size = addMeasuredSize(size, input.position() - keyBytesBefore);
                // Strictly ascending keys cannot repeat an earlier key, so the common sorted
                // payload skips the duplicate hash lookup; unsorted payloads keep full checks.
                boolean checkDuplicate = !sorted;
                if (previousKey != null) {
                    int ordering = previousKey.compareTo(key);
                    if (ordering == 0) {
                        throw new CacheException("Duplicate standalone map key: " + key);
                    }
                    if (ordering > 0) {
                        sorted = false;
                        checkDuplicate = true;
                    }
                }
                if (checkDuplicate && containsKey(key)) {
                    throw new CacheException("Duplicate standalone map key: " + key);
                }
                previousKey = key;

                int valueBytesBefore = input.position();
                Object value = readValue(input, depth + 1);
                size = addMeasuredSize(size, input.position() - valueBytesBefore);
                super.put(key, value);
            }
            this.encodedValueSize = (int) addMeasuredSize(1L, size);
            this.keysSorted = sorted;
        }
    }

    /** Result of one traversal that both defensively copies and measures a standalone value. */
    public static final class CopiedValue {
        private Object value;
        private int encodedSize;

        private CopiedValue() {
        }

        public Object value() {
            return value;
        }

        public int encodedSize() {
            return encodedSize;
        }
    }

    /**
     * Validates, defensively copies, and measures one standalone value in a single traversal.
     * The returned size includes the value type identifier and exactly matches the v1 encoding.
     */
    public static CopiedValue copyAndMeasureValue(Object value) {
        if (value == null) {
            throw new CacheException("Cache value must not be null");
        }
        CopiedValue result = new CopiedValue();
        long measuredSize = copyAndMeasureValue(value, 0, 1, result);
        if (measuredSize > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new CacheException("Standalone value exceeds the maximum payload size");
        }
        result.encodedSize = (int) measuredSize;
        return result;
    }

    /**
     * Copies and measures one node. Copy and measurement depths are tracked separately to
     * preserve the bounds enforced by the former copy-then-measure sequence.
     */
    private static long copyAndMeasureValue(Object value, int copyDepth, int measureDepth,
                                            CopiedValue result) {
        checkDepth(copyDepth);
        checkDepth(measureDepth);
        if (value == null) {
            result.value = null;
            return 1L;
        }
        if (value instanceof String) {
            String string = (String) value;
            long utf8Length = measureUtf8Length(string);
            result.value = string;
            return addMeasuredSize(5L, utf8Length);
        }
        if (value instanceof Boolean || value instanceof Byte) {
            result.value = value;
            return 2L;
        }
        if (value instanceof Integer || value instanceof Float) {
            result.value = value;
            return 5L;
        }
        if (value instanceof Long || value instanceof Double) {
            result.value = value;
            return 9L;
        }
        if (value instanceof Short || value instanceof Character) {
            result.value = value;
            return 3L;
        }
        if (value instanceof byte[]) {
            byte[] array = (byte[]) value;
            checkArrayLength(array.length);
            result.value = array.clone();
            return 5L + array.length;
        }
        if (value instanceof boolean[]) {
            boolean[] array = (boolean[]) value;
            checkArrayLength(array.length);
            result.value = array.clone();
            return 5L + array.length;
        }
        if (value instanceof int[]) {
            int[] array = (int[]) value;
            checkArrayLength(array.length);
            result.value = array.clone();
            return 5L + (long) array.length * 4L;
        }
        if (value instanceof long[]) {
            long[] array = (long[]) value;
            checkArrayLength(array.length);
            result.value = array.clone();
            return 5L + (long) array.length * 8L;
        }
        if (value instanceof float[]) {
            float[] array = (float[]) value;
            checkArrayLength(array.length);
            result.value = array.clone();
            return 5L + (long) array.length * 4L;
        }
        if (value instanceof String[]) {
            String[] array = (String[]) value;
            checkArrayLength(array.length);
            String[] copy = array.clone();
            long size = 5L;
            // Measure the defensive copy itself so concurrent caller mutation cannot make
            // the recorded size disagree with the bytes represented by the copied value.
            for (String element : copy) {
                if (element != null) {
                    size = addMeasuredSize(size, addMeasuredSize(4L, measureUtf8Length(element)));
                } else {
                    size = addMeasuredSize(size, 4L);
                }
            }
            result.value = copy;
            return size;
        }
        if (value instanceof Map<?, ?>) {
            Map<?, ?> map = (Map<?, ?>) value;
            int count = map.size();
            if (count > MAX_ENTRIES) {
                throw new CacheException("A map may contain at most " + MAX_ENTRIES + " entries");
            }
            if (count == 0) {
                StoredStandaloneMap copy = new StoredStandaloneMap();
                result.value = copy;
                return copy.encodedValueSize;
            }
            String[] keys = new String[count];
            Object[] rawValues = new Object[count];
            long mapSize = 4L;
            boolean sorted = true;
            String previousKey = null;
            int index = 0;
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                Object key = entry.getKey();
                if (!(key instanceof String)) {
                    throw new CacheException("Map keys must be non-null strings");
                }
                String stringKey = (String) key;
                // Capture both halves immediately: Map.Entry instances may be reused views.
                Object rawValue = entry.getValue();
                // All keys are validated before any value is copied, preserving the original
                // key-before-value error precedence.
                int keyLength = Utf8Codec.validateCacheKeyAndGetLength(stringKey);
                mapSize = addMeasuredSize(mapSize, 4L + keyLength);
                if (index == keys.length) {
                    // A concurrently growing map exceeded its reported size; grow defensively.
                    keys = Arrays.copyOf(keys, keys.length * 2);
                    rawValues = Arrays.copyOf(rawValues, rawValues.length * 2);
                }
                keys[index] = stringKey;
                rawValues[index] = rawValue;
                if (previousKey != null && previousKey.compareTo(stringKey) > 0) {
                    sorted = false;
                }
                previousKey = stringKey;
                index++;
            }
            if (index != keys.length) {
                keys = Arrays.copyOf(keys, index);
                rawValues = Arrays.copyOf(rawValues, index);
            }
            if (!sorted) {
                sortPairs(keys, rawValues, index);
            }
            StoredStandaloneMap copy = new StoredStandaloneMap(keys, rawValues, mapSize,
                    copyDepth + 1, measureDepth + 1, result);
            result.value = copy;
            return copy.encodedValueSize;
        }
        throw new CacheException("Unsupported standalone value type: " + value.getClass().getName());
    }

    /**
     * Sorts parallel key/value arrays by key. Small maps use an in-place insertion sort that
     * allocates nothing; larger unsorted maps sort an index-ordered pair array once.
     */
    private static void sortPairs(String[] keys, Object[] values, int count) {
        if (count <= 32) {
            for (int i = 1; i < count; i++) {
                String key = keys[i];
                Object value = values[i];
                int j = i - 1;
                while (j >= 0 && keys[j].compareTo(key) > 0) {
                    keys[j + 1] = keys[j];
                    values[j + 1] = values[j];
                    j--;
                }
                keys[j + 1] = key;
                values[j + 1] = value;
            }
            return;
        }
        KeyValue[] pairs = new KeyValue[count];
        for (int i = 0; i < count; i++) {
            pairs[i] = new KeyValue(keys[i], values[i]);
        }
        Arrays.sort(pairs, (left, right) -> left.key.compareTo(right.key));
        for (int i = 0; i < count; i++) {
            keys[i] = pairs[i].key;
            values[i] = pairs[i].value;
        }
    }

    /** Sort carrier for unsorted non-trivial maps; never stored in the cache. */
    private static final class KeyValue {
        final String key;
        final Object value;

        KeyValue(String key, Object value) {
            this.key = key;
            this.value = value;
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
        return copyStoredValue(value, 0);
    }

    /**
     * Copies a value that has already passed standalone validation. Keep this dispatch
     * separate from the caller-input validation path: cache hits should not repeat UTF-8,
     * key-ordering, or size checks that were completed when the value was stored.
     */
    private static Object copyStoredValue(Object value, int depth) {
        checkDepth(depth);
        if (value == null) {
            return null;
        }

        if (value instanceof String || value instanceof Boolean || value instanceof Character) {
            return value;
        }
        // Number covers all six supported numeric wrappers in one type test. Check exact
        // wrapper classes so unsupported Number subclasses remain rejected.
        if (value instanceof Number) {
            Class<?> valueType = value.getClass();
            if (valueType == Integer.class || valueType == Long.class || valueType == Float.class
                    || valueType == Double.class || valueType == Short.class || valueType == Byte.class) {
                return value;
            }
        }

        if (value instanceof byte[]) return ((byte[]) value).clone();
        if (value instanceof boolean[]) return ((boolean[]) value).clone();
        if (value instanceof int[]) return ((int[]) value).clone();
        if (value instanceof long[]) return ((long[]) value).clone();
        if (value instanceof float[]) return ((float[]) value).clone();
        if (value instanceof String[]) return ((String[]) value).clone();
        if (value instanceof Map<?, ?>) {
            Map<?, ?> map = (Map<?, ?>) value;
            Map<String, Object> copy = new LinkedHashMap<String, Object>(capacityFor(map.size()));
            // Stored maps have already had their keys validated and sorted. Iterate entries
            // directly to avoid a temporary key list and a second hash lookup per value.
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                copy.put((String) entry.getKey(), copyStoredValue(entry.getValue(), depth + 1));
            }
            return copy;
        }
        throw new CacheException("Unsupported standalone value type: " + value.getClass().getName());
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

    /** Returns true when a standalone value is immutable and needs no defensive copy. */
    public static boolean isImmutableStandaloneValue(Object value) {
        return value instanceof String || value instanceof Boolean || value instanceof Integer
                || value instanceof Long || value instanceof Float || value instanceof Double
                || value instanceof Short || value instanceof Byte || value instanceof Character;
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

    private static Map<String, Object> readMap(StandaloneInput input, int depth)
            throws IOException {
        checkDepth(depth);
        int count = input.readInt();
        if (count < 0 || count > MAX_ENTRIES) {
            throw new CacheException("Invalid standalone map entry count");
        }
        return new StoredStandaloneMap(input, depth, count);
    }

    private static Object readValue(StandaloneInput input, int depth) throws IOException {
        checkDepth(depth);
        int type = input.readUnsignedByte();
        switch (type) {
            case NULL: return null;
            case STRING: return input.readString(false);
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
                return input.readIntArray(length);
            }
            case LONG_ARRAY: {
                int length = readArrayLength(input);
                return input.readLongArray(length);
            }
            case FLOAT_ARRAY: {
                int length = readArrayLength(input);
                return input.readFloatArray(length);
            }
            case STRING_ARRAY: {
                int length = readArrayLength(input);
                String[] values = new String[length];
                for (int i = 0; i < length; i++) values[i] = input.readString(true);
                return values;
            }
            case MAP: return readMap(input, depth + 1);
            default: throw new CacheException("Unknown standalone type identifier: " + type);
        }
    }

    private static boolean readBoolean(StandaloneInput input) throws IOException {
        int value = input.readUnsignedByte();
        if (value != 0 && value != 1) {
            throw new CacheException("Invalid Boolean value in standalone payload");
        }
        return value == 1;
    }

    private static int readArrayLength(StandaloneInput input) throws IOException {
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

    /**
     * Bounded byte-array reader for standalone snapshots. The inherited cursor lets primitive
     * arrays be decoded directly from the immutable payload without an intermediate byte buffer.
     */
    /**
     * Plain unsynchronized cursor over an immutable standalone payload. It does not extend
     * {@code ByteArrayInputStream}, so no inherited monitor or availability bookkeeping is
     * involved in decoding.
     */
    private static final class StandaloneInput {
        private final byte[] data;
        private final int limit;
        private int position;

        StandaloneInput(byte[] encoded) {
            this.data = encoded;
            this.limit = encoded.length;
        }

        int position() {
            return position;
        }

        boolean hasRemaining() {
            return position < limit;
        }

        int remaining() {
            return limit - position;
        }

        void skipFully(long count) throws IOException {
            if (count < 0L || count > remaining()) {
                throw new EOFException("Truncated standalone payload");
            }
            position += (int) count;
        }

        int readUnsignedByte() throws IOException {
            if (position >= limit) throw new EOFException("Truncated standalone payload");
            return data[position++] & 0xFF;
        }

        byte readByte() throws IOException {
            return (byte) readUnsignedByte();
        }

        short readShort() throws IOException {
            return (short) ((readUnsignedByte() << 8) | readUnsignedByte());
        }

        char readChar() throws IOException {
            return (char) ((readUnsignedByte() << 8) | readUnsignedByte());
        }

        int readInt() throws IOException {
            requireAvailable(Integer.BYTES);
            int value = (int) INT_ARRAY_BE.get(data, position);
            position += Integer.BYTES;
            return value;
        }

        long readLong() throws IOException {
            requireAvailable(Long.BYTES);
            long value = (long) LONG_ARRAY_BE.get(data, position);
            position += Long.BYTES;
            return value;
        }

        void readFully(byte[] destination) throws IOException {
            requireAvailable(destination.length);
            System.arraycopy(data, position, destination, 0, destination.length);
            position += destination.length;
        }

        String readString(boolean nullable) throws IOException {
            int length = readInt();
            if (nullable && length == -1) return null;
            if (length < 0 || length > MAX_STRING_BYTES || length > remaining()) {
                throw new CacheException("Invalid standalone string length");
            }
            if (length == 0) return "";

            int offset = position;
            // Match readFully's cursor semantics: the encoded slice is consumed even if strict
            // UTF-8 validation rejects it, while avoiding a temporary per-string byte array.
            position += length;
            if (Utf8Codec.isAsciiBytes(data, offset, length)) {
                return new String(data, offset, length, StandardCharsets.ISO_8859_1);
            }
            try {
                return Utf8Codec.decodeStrict(data, offset, length);
            } catch (CharacterCodingException e) {
                throw new CacheException("Standalone string contains invalid UTF-8", e);
            }
        }

        /**
         * Reads a map key, validating the wire length against the cache-key rules before
         * decoding. The strict UTF-8 decode already guarantees the key has no unpaired
         * surrogates, so no second character-level validation pass is needed.
         */
        String readKey() throws IOException {
            int length = readInt();
            if (length == -1) {
                throw new CacheException("Cache key must not be null");
            }
            if (length == 0) {
                throw new CacheException("Cache key must not be empty");
            }
            if (length < 0 || length > MAX_STRING_BYTES || length > remaining()) {
                throw new CacheException("Invalid standalone string length");
            }
            if (length > 1024) {
                // Validate the complete string first so malformed UTF-8 keeps precedence over
                // the cache-key length limit, matching the previous validate-after-decode order.
                int offset = position;
                position += length;
                validateKeyUtf8(data, offset, length);
                throw new CacheException("Cache key exceeds 1,024 UTF-8 bytes");
            }
            int offset = position;
            position += length;
            if (Utf8Codec.isAsciiBytes(data, offset, length)) {
                return new String(data, offset, length, StandardCharsets.ISO_8859_1);
            }
            try {
                return Utf8Codec.decodeStrict(data, offset, length);
            } catch (CharacterCodingException e) {
                throw new CacheException("Standalone string contains invalid UTF-8", e);
            }
        }

        private static void validateKeyUtf8(byte[] data, int offset, int length) {
            try {
                Utf8Codec.decodeStrict(data, offset, length);
            } catch (CharacterCodingException e) {
                throw new CacheException("Standalone string contains invalid UTF-8", e);
            }
        }

        int[] readIntArray(int length) throws IOException {
            int byteLength = checkedByteLength(length, Integer.BYTES);
            requireArrayAvailable(byteLength);
            int[] values = new int[length];
            int offset = position;
            for (int i = 0; i < length; i++) {
                values[i] = (int) INT_ARRAY_BE.get(data, offset);
                offset += Integer.BYTES;
            }
            position = offset;
            return values;
        }

        long[] readLongArray(int length) throws IOException {
            int byteLength = checkedByteLength(length, Long.BYTES);
            requireArrayAvailable(byteLength);
            long[] values = new long[length];
            int offset = position;
            for (int i = 0; i < length; i++) {
                values[i] = (long) LONG_ARRAY_BE.get(data, offset);
                offset += Long.BYTES;
            }
            position = offset;
            return values;
        }

        float[] readFloatArray(int length) throws IOException {
            int byteLength = checkedByteLength(length, Integer.BYTES);
            requireArrayAvailable(byteLength);
            float[] values = new float[length];
            int offset = position;
            for (int i = 0; i < length; i++) {
                values[i] = Float.intBitsToFloat((int) INT_ARRAY_BE.get(data, offset));
                offset += Integer.BYTES;
            }
            position = offset;
            return values;
        }

        private static int checkedByteLength(int length, int bytesPerElement) throws IOException {
            long byteLength = (long) length * bytesPerElement;
            if (length < 0 || byteLength > Integer.MAX_VALUE) {
                throw new CacheException("Invalid standalone array length");
            }
            return (int) byteLength;
        }

        private void requireArrayAvailable(int required) {
            if (required < 0 || required > remaining()) {
                throw new CacheException("Truncated standalone array");
            }
        }

        private void requireAvailable(int required) throws IOException {
            if (required < 0 || required > remaining()) {
                throw new EOFException("Truncated standalone payload");
            }
        }
    }

    /** Unsynchronized growable big-endian writer for standalone payloads. */
    private static final class StandaloneWriter {
        private byte[] buffer;
        private int size;

        StandaloneWriter(int initialCapacity) {
            buffer = new byte[initialCapacity];
        }

        int size() {
            return size;
        }

        void writeMap(Map<?, ?> values, int depth, Map<String, EncodedValueRange> ranges) {
            checkDepth(depth);
            if (values.size() > MAX_ENTRIES) {
                throw new CacheException("A map may contain at most " + MAX_ENTRIES + " entries");
            }
            if (values instanceof SnapshotMapView) {
                SnapshotMapView snapshot = (SnapshotMapView) values;
                writeInt(values.size());
                snapshot.writeEntriesTo((key, value) -> {
                    writeCacheKey(key);
                    int start = size;
                    writeValue(value, depth + 1);
                    if (ranges != null) {
                        ranges.put(key, new EncodedValueRange(start, size - start));
                    }
                });
                return;
            }

            // Stored maps carry the result of the ordering check from copy/decode time.
            // Skip the O(N) verification scan for these internally owned values.
            if (values instanceof StoredStandaloneMap
                    && ((StoredStandaloneMap) values).keysSorted) {
                writeInt(values.size());
                for (Map.Entry<?, ?> entry : values.entrySet()) {
                    String key = (String) entry.getKey();
                    writeCacheKey(key);
                    int start = size;
                    writeValue(entry.getValue(), depth + 1);
                    if (ranges != null) {
                        ranges.put(key, new EncodedValueRange(start, size - start));
                    }
                }
                return;
            }

            // Ordinary LinkedHashMaps may be user-owned; verify ordering before using their
            // iteration order, preserving the previous behavior for those maps.
            if (values instanceof LinkedHashMap<?, ?>) {
                boolean sorted = true;
                String previousKey = null;
                for (Map.Entry<?, ?> entry : values.entrySet()) {
                    if (!(entry.getKey() instanceof String)) {
                        throw new CacheException("Map keys must be non-null strings");
                    }
                    String key = (String) entry.getKey();
                    if (previousKey != null && previousKey.compareTo(key) > 0) {
                        sorted = false;
                    }
                    previousKey = key;
                }
                if (sorted) {
                    writeInt(values.size());
                    for (Map.Entry<?, ?> entry : values.entrySet()) {
                        String key = (String) entry.getKey();
                        writeCacheKey(key);
                        int start = size;
                        writeValue(entry.getValue(), depth + 1);
                        if (ranges != null) {
                            ranges.put(key, new EncodedValueRange(start, size - start));
                        }
                    }
                    return;
                }
            }

            List<String> keys = new ArrayList<String>(values.size());
            for (Object key : values.keySet()) {
                if (!(key instanceof String)) {
                    throw new CacheException("Map keys must be non-null strings");
                }
                keys.add((String) key);
            }
            Collections.sort(keys);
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
                writeBooleanArray(values);
            } else if (value instanceof int[]) {
                int[] values = (int[]) value;
                checkArrayLength(values.length);
                writeByte(INT_ARRAY);
                writeInt(values.length);
                writeIntArray(values);
            } else if (value instanceof long[]) {
                long[] values = (long[]) value;
                checkArrayLength(values.length);
                writeByte(LONG_ARRAY);
                writeInt(values.length);
                writeLongArray(values);
            } else if (value instanceof float[]) {
                float[] values = (float[]) value;
                checkArrayLength(values.length);
                writeByte(FLOAT_ARRAY);
                writeInt(values.length);
                writeFloatArray(values);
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

        /**
         * Writes a cache key as {@code [4-byte BE length][UTF-8 bytes]} in one pass over the
         * characters. The length slot is backpatched after the bytes are written, so the value
         * is never measured and then encoded twice.
         */
        private void writeCacheKey(String value) {
            if (value == null) {
                throw new CacheException("Map keys must be non-null strings");
            }
            if (value.isEmpty()) {
                throw new CacheException("Cache key must not be empty");
            }
            writeLengthPrefixedUtf8(value, 1024, true);
        }

        private void writeString(String value) {
            writeLengthPrefixedUtf8(value, MAX_STRING_BYTES, false);
        }

        /**
         * Single-pass UTF-8 encode with a fixed 4-byte big-endian length slot that is patched
         * after encoding. ASCII content copies directly into the payload buffer; non-ASCII
         * content continues inline in bounded chunks. While the encoded length stays within
         * {@code maxBytes} the characters are written as they are validated; past that point
         * writing stops and the remaining characters are still validated so invalid Unicode
         * keeps error precedence over the length limit.
         */
        private void writeLengthPrefixedUtf8(String value, int maxBytes, boolean isCacheKey) {
            int charLength = value.length();
            ensureCapacity(4);
            int lengthOffset = size;
            size += 4;
            int start = size;
            int i = 0;

            // ASCII prefix: each character maps to exactly one byte.
            int asciiLimit = Math.min(charLength, maxBytes);
            for (; i < asciiLimit; i++) {
                char c = value.charAt(i);
                if (c > 0x7F) {
                    break;
                }
                if (size == buffer.length) {
                    ensureCapacity(1);
                }
                buffer[size++] = (byte) c;
            }
            long utf8Length = size - start;

            while (i < charLength) {
                int chunkEnd = Math.min(charLength, i + UTF8_ENCODE_CHUNK_CHARS);
                if (chunkEnd < charLength && Character.isHighSurrogate(value.charAt(chunkEnd - 1))
                        && Character.isLowSurrogate(value.charAt(chunkEnd))) {
                    chunkEnd++;
                }
                // Reserve worst-case room for the chunk only while its bytes are still written.
                boolean writing = utf8Length <= maxBytes;
                if (writing) {
                    ensureCapacity((chunkEnd - i) * 3);
                }
                while (i < chunkEnd) {
                    char c = value.charAt(i++);
                    if (c <= 0x7F) {
                        utf8Length++;
                        if (writing) {
                            buffer[size++] = (byte) c;
                        }
                    } else if (c <= 0x7FF) {
                        utf8Length += 2;
                        if (writing) {
                            buffer[size++] = (byte) (0xC0 | (c >>> 6));
                            buffer[size++] = (byte) (0x80 | (c & 0x3F));
                        }
                    } else if (Character.isHighSurrogate(c)) {
                        if (i >= charLength || !Character.isLowSurrogate(value.charAt(i))) {
                            throw new CacheException(isCacheKey
                                    ? "Cache key contains invalid Unicode"
                                    : "Standalone string contains invalid Unicode");
                        }
                        int codePoint = Character.toCodePoint(c, value.charAt(i++));
                        utf8Length += 4;
                        if (writing) {
                            buffer[size++] = (byte) (0xF0 | (codePoint >>> 18));
                            buffer[size++] = (byte) (0x80 | ((codePoint >>> 12) & 0x3F));
                            buffer[size++] = (byte) (0x80 | ((codePoint >>> 6) & 0x3F));
                            buffer[size++] = (byte) (0x80 | (codePoint & 0x3F));
                        }
                    } else if (Character.isLowSurrogate(c)) {
                        throw new CacheException(isCacheKey
                                ? "Cache key contains invalid Unicode"
                                : "Standalone string contains invalid Unicode");
                    } else {
                        utf8Length += 3;
                        if (writing) {
                            buffer[size++] = (byte) (0xE0 | (c >>> 12));
                            buffer[size++] = (byte) (0x80 | ((c >>> 6) & 0x3F));
                            buffer[size++] = (byte) (0x80 | (c & 0x3F));
                        }
                    }
                }
            }
            if (utf8Length > MAX_STRING_BYTES) {
                throw new CacheException("Standalone string exceeds the maximum encoded size");
            }
            if (utf8Length > maxBytes) {
                throw new CacheException(isCacheKey
                        ? "Cache key exceeds 1,024 UTF-8 bytes"
                        : "Standalone string exceeds the maximum encoded size");
            }
            INT_ARRAY_BE.set(buffer, lengthOffset, (int) utf8Length);
        }

        private void writeBooleanArray(boolean[] values) {
            ensureCapacity(values.length);
            int offset = size;
            for (boolean value : values) {
                buffer[offset++] = (byte) (value ? 1 : 0);
            }
            size = offset;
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
            INT_ARRAY_BE.set(buffer, size, value);
            size += 4;
        }

        private void writeLong(long value) {
            ensureCapacity(8);
            LONG_ARRAY_BE.set(buffer, size, value);
            size += 8;
        }

        private void writeIntArray(int[] values) {
            int byteLength = Math.multiplyExact(values.length, Integer.BYTES);
            ensureCapacity(byteLength);
            int offset = size;
            for (int value : values) {
                INT_ARRAY_BE.set(buffer, offset, value);
                offset += Integer.BYTES;
            }
            size = offset;
        }

        private void writeLongArray(long[] values) {
            int byteLength = Math.multiplyExact(values.length, Long.BYTES);
            ensureCapacity(byteLength);
            int offset = size;
            for (long value : values) {
                LONG_ARRAY_BE.set(buffer, offset, value);
                offset += Long.BYTES;
            }
            size = offset;
        }

        private void writeFloatArray(float[] values) {
            int byteLength = Math.multiplyExact(values.length, Integer.BYTES);
            ensureCapacity(byteLength);
            int offset = size;
            for (float value : values) {
                INT_ARRAY_BE.set(buffer, offset, Float.floatToRawIntBits(value));
                offset += Integer.BYTES;
            }
            size = offset;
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
            return size == buffer.length ? buffer : Arrays.copyOf(buffer, size);
        }
    }

}

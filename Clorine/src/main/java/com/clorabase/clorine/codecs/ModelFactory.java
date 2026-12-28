package com.clorabase.clorine.codecs;

import com.clorabase.clorine.CacheException;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;

/** Caches reflective model metadata and creates model instances. */
public final class ModelFactory {
    private static final ClassValue<ModelMetadata> METADATA =
            new ClassValue<>() {
                @Override
                protected ModelMetadata computeValue(Class<?> type) {
                    return inspect(type);
                }
            };

    private ModelFactory() {
    }

    /** Returns cached metadata, validating the model type on the first lookup. */
    public static ModelMetadata metadata(Class<?> type) {
        if (type == null) {
            throw new CacheException("Model type must not be null");
        }
        return METADATA.get(type);
    }

    /** Validates and caches the model's constructor and persistent fields. */
    public static void validate(Class<?> type) {
        metadata(type);
    }

    /** Creates a model instance using cached metadata for the supplied type. */
    public static <T> T instantiate(Class<T> type) {
        return instantiate(type, metadata(type));
    }

    /**
     * Creates a model instance using metadata already resolved by the caller.
     * This lets decode paths share one ClassValue lookup between construction
     * and field decoding.
     */
    public static <T> T instantiate(Class<T> type, ModelMetadata metadata) {
        if (type == null) {
            throw new CacheException("Model type must not be null");
        }
        if (metadata == null || metadata.constructor.getDeclaringClass() != type) {
            throw new CacheException("Model metadata does not match model type: "
                    + type.getName());
        }
        try {
            // invokeExact links to the pre-resolved (Object)Object handle: no reflective
            // argument boxing, access check, or InvocationTargetException allocation.
            return type.cast(metadata.constructorHandle.invokeExact());
        } catch (Throwable failure) {
            throw new CacheException("Model constructor failed: " + type.getName(), failure);
        }
    }

    private static ModelMetadata inspect(Class<?> type) {
        if (!Modifier.isPublic(type.getModifiers())
                || Modifier.isAbstract(type.getModifiers()) || type.isInterface()
                || type.isPrimitive() || type.isArray()) {
            throw new CacheException("Model type must be a public, concrete class");
        }

        final Constructor<?> constructor;
        try {
            constructor = type.getConstructor();
        } catch (NoSuchMethodException e) {
            throw new CacheException("Model must have a public no-argument constructor: "
                    + type.getName(), e);
        } catch (SecurityException e) {
            throw new CacheException("Unable to inspect model constructor: "
                    + type.getName(), e);
        }
        final MethodHandles.Lookup lookup = MethodHandles.lookup();
        final MethodHandle constructorHandle;
        try {
            constructorHandle = lookup.unreflectConstructor(constructor)
                    .asType(MethodType.methodType(Object.class));
        } catch (IllegalAccessException e) {
            throw new CacheException("Model constructor is not accessible: " + type.getName(), e);
        }

        Map<String, Field> fieldsByName = new HashMap<String, Field>();
        Class<?> current = type;
        while (current != null && current != Object.class) {
            Field[] declaredFields;
            try {
                declaredFields = current.getDeclaredFields();
            } catch (SecurityException e) {
                throw new CacheException("Unable to inspect model fields: "
                        + current.getName(), e);
            }

            for (Field field : declaredFields) {
                int modifiers = field.getModifiers();
                if (Modifier.isStatic(modifiers) || Modifier.isTransient(modifiers)
                        || field.isSynthetic()) {
                    continue;
                }
                if (Modifier.isFinal(modifiers)) {
                    throw new CacheException("Final model fields are not supported: "
                            + current.getName() + "." + field.getName());
                }
                if (!isSupportedFieldType(field.getType())) {
                    throw new CacheException("Unsupported model field type for "
                            + current.getName() + "." + field.getName() + ": "
                            + field.getType().getName());
                }
                if (fieldsByName.containsKey(field.getName())) {
                    throw new CacheException("Duplicate model field name in class hierarchy: "
                            + field.getName());
                }
                String message = "Unable to access model field: " + current.getName() + "." + field.getName();
                try {
                    field.setAccessible(true);
                } catch (SecurityException e) {
                    throw new CacheException(message, e);
                } catch (RuntimeException e) {
                    // Includes module-access failures on newer JVMs.
                    throw new CacheException(message, e);
                }
                fieldsByName.put(field.getName(), field);
            }
            current = current.getSuperclass();
        }

        if (fieldsByName.size() > PayloadCodec.MAX_FIELDS) {
            throw new CacheException("A model may contain at most "
                    + PayloadCodec.MAX_FIELDS + " fields");
        }

        Field[] fields = fieldsByName.values().toArray(new Field[0]);
        Arrays.sort(fields, new Comparator<Field>() {
            @Override
            public int compare(Field left, Field right) {
                return left.getName().compareTo(right.getName());
            }
        });

        // Resolve persisted field names to stable positions once. The decoder can then
        // use the field index for both lookup and duplicate detection without retaining
        // a second Field reference in the name map.
        Map<String, Integer> fieldIndices = new HashMap<String, Integer>(
                Math.max(16, fields.length * 2));
        byte[][] fieldNameBytes = new byte[fields.length][];
        byte[][] fieldHeaderBytes = new byte[fields.length][];
        byte[] fieldTypes = new byte[fields.length];
        boolean[] fieldIsPrimitive = new boolean[fields.length];
        MethodHandle[] fieldGetters = new MethodHandle[fields.length];
        MethodHandle[] fieldSetters = new MethodHandle[fields.length];
        int referenceFieldCount = 0;
        long fixedBaseEncodedBytes = PayloadCodec.uvarintSize(fields.length);
        for (int i = 0; i < fields.length; i++) {
            Field field = fields[i];
            String fieldName = field.getName();
            fieldIndices.put(fieldName, i);
            byte[] nameBytes = PayloadCodec.encodeFieldName(fieldName);
            fieldNameBytes[i] = nameBytes;
            Class<?> fieldType = field.getType();
            byte tag = (byte) PayloadCodec.fieldTypeTag(fieldType);
            fieldTypes[i] = tag;
            fieldIsPrimitive[i] = fieldType.isPrimitive();
            fieldHeaderBytes[i] = PayloadCodec.encodeFieldHeader(nameBytes, tag);
            fixedBaseEncodedBytes += fieldHeaderBytes[i].length;
            if (fieldIsPrimitive[i]) {
                fixedBaseEncodedBytes += PayloadCodec.primitiveFieldEncodedSize(tag & 0xFF);
            } else {
                referenceFieldCount++;
            }
            try {
                // Keep primitive values primitive across the cached accessor boundary; only
                // reference fields use erased Object signatures.
                Class<?> accessorType = fieldType.isPrimitive() ? fieldType : Object.class;
                fieldGetters[i] = lookup.unreflectGetter(field)
                        .asType(MethodType.methodType(accessorType, Object.class));
                fieldSetters[i] = lookup.unreflectSetter(field)
                        .asType(MethodType.methodType(void.class, Object.class, accessorType));
            } catch (IllegalAccessException e) {
                throw new CacheException("Unable to access model field: "
                        + field.getDeclaringClass().getName() + "." + fieldName, e);
            }
            if (fixedBaseEncodedBytes > PayloadCodec.MAX_PAYLOAD_SIZE) {
                throw new CacheException("Serialized payload exceeds "
                        + PayloadCodec.MAX_PAYLOAD_SIZE + " bytes");
            }
        }
        int[] referenceFieldIndices = new int[referenceFieldCount];
        int referencePosition = 0;
        for (int i = 0; i < fieldIsPrimitive.length; i++) {
            if (!fieldIsPrimitive[i]) {
                referenceFieldIndices[referencePosition++] = i;
            }
        }
        return new ModelMetadata(constructor, constructorHandle, fields, fieldIndices,
                fieldNameBytes, fieldHeaderBytes, fieldTypes, fieldIsPrimitive,
                fieldGetters, fieldSetters, (int) fixedBaseEncodedBytes,
                referenceFieldIndices);
    }

    private static boolean isSupportedFieldType(Class<?> type) {
        return type == String.class
                || type == boolean.class || type == Boolean.class
                || type == int.class || type == Integer.class
                || type == long.class || type == Long.class
                || type == float.class || type == Float.class
                || type == byte.class || type == Byte.class
                || type == String[].class || type == boolean[].class
                || type == int[].class || type == long[].class
                || type == float[].class || type == byte[].class;
    }

    /** Immutable field and constructor metadata associated with one model class. */
    public static final class ModelMetadata {
        public final Constructor<?> constructor;
        /** Pre-resolved (Object)Object constructor handle invoked with invokeExact. */
        final MethodHandle constructorHandle;
        public final Field[] fields;
        /** UTF-8 field names aligned with {@link #fields}, prepared once per model class. */
        public final byte[][] fieldNameBytes;
        /**
         * Precomputed {@code [uvarint nameLength, nameBytes, typeTag]} header for each field,
         * aligned with {@link #fields}, so encoding writes the header as one contiguous block.
         */
        final byte[][] fieldHeaderBytes;
        /** Stable payload type tag for each field, aligned with {@link #fields}. */
        public final byte[] fieldTypes;
        /** Whether each field uses a primitive reflective accessor. */
        public final boolean[] fieldIsPrimitive;
        /** Erased {@code (Object)Object} field getters invoked with invokeExact. */
        final MethodHandle[] fieldGetters;
        /** Erased {@code (Object,Object)void} field setters invoked with invokeExact. */
        final MethodHandle[] fieldSetters;
        /** Number of persistent fields in {@link #fields}. */
        final int fieldCount;
        /** Encoded bytes that are invariant for this model class. */
        public final int fixedBaseEncodedBytes;
        /** Indices of reference fields; primitive fields are included in the fixed base. */
        public final int[] referenceFieldIndices;
        private final Map<String, Integer> fieldIndices;

        public ModelMetadata(Constructor<?> constructor, MethodHandle constructorHandle,
                      Field[] fields, Map<String, Integer> fieldIndices,
                      byte[][] fieldNameBytes, byte[][] fieldHeaderBytes, byte[] fieldTypes,
                      boolean[] fieldIsPrimitive, MethodHandle[] fieldGetters,
                      MethodHandle[] fieldSetters, int fixedBaseEncodedBytes,
                      int[] referenceFieldIndices) {
            this.constructor = constructor;
            this.constructorHandle = constructorHandle;
            this.fields = fields;
            this.fieldCount = fields.length;
            this.fieldIndices = fieldIndices;
            this.fieldNameBytes = fieldNameBytes;
            this.fieldHeaderBytes = fieldHeaderBytes;
            this.fieldTypes = fieldTypes;
            this.fieldIsPrimitive = fieldIsPrimitive;
            this.fieldGetters = fieldGetters;
            this.fieldSetters = fieldSetters;
            this.fixedBaseEncodedBytes = fixedBaseEncodedBytes;
            this.referenceFieldIndices = referenceFieldIndices;
        }

        /** Returns the deterministic field-array index, or -1 for an unknown field. */
        public int fieldIndex(String name) {
            Integer index = fieldIndices.get(name);
            return index == null ? -1 : index;
        }
    }
}

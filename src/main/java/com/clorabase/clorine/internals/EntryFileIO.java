package com.clorabase.clorine.internals;

import com.clorabase.clorine.codecs.PayloadCodec;
import com.clorabase.clorine.codecs.Utf8Codec;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.SequenceInputStream;
import java.io.Serial;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32;

/**
 * Owns the Clorine entry-file format and physical entry-file I/O.
 */
public final class EntryFileIO {

    private static final int MAGIC = 0x43;
    private static final int FORMAT_VERSION = 1;
    private static final long FIXED_FILE_BYTES = 1L + 4L + 4L + 4L + 4L;
    /**
     * Files up to this size are read in one bulk read; larger files stream.
     */
    private static final long SMALL_FILE_READ_BYTES = 256L * 1024L;
    private static final int DIRECT_WRITE_BUFFER_BYTES = 64 * 1024;
    private static final int DIRECT_READ_BUFFER_BYTES = 64 * 1024;
    private static final ThreadLocal<byte[]> READ_BUFFER = ThreadLocal.withInitial(() -> new byte[4 * 1024]);
    private static final ThreadLocal<byte[]> WRITE_BUFFER = ThreadLocal.withInitial(() -> new byte[4 * 1024]);

    private final File entriesDirectory;
    private final File temporaryDirectory;
    private final AtomicLong temporaryFileCounter = new AtomicLong();

    public EntryFileIO(File entriesDirectory, File temporaryDirectory) {
        this.entriesDirectory = entriesDirectory;
        this.temporaryDirectory = temporaryDirectory;
    }

    public File fileForKey(String key) {
        return fileForKey(Utf8Codec.encodeCacheKey(key));
    }

    public File fileForKey(byte[] keyBytes) {
        return new File(entriesDirectory, sha256Hex(keyBytes) + ".clor");
    }

    public boolean entryExists(String key) {
        return entryExists(fileForKey(key));
    }

    public boolean entryExists(File file) {
        return file.exists();
    }

    public static long completeFileSize(String key, int payloadSize) {
        return completeFileSize(Utf8Codec.encodeCacheKey(key), payloadSize);
    }

    public static long completeFileSize(byte[] keyBytes, int payloadSize) {
        return FIXED_FILE_BYTES + keyBytes.length + (long) payloadSize;
    }

    /**
     * Temporary entry content prepared without holding the disk mutation lock. The atomic move
     * is performed later while the caller owns that lock, making the new entry visible as one
     * short commit operation.
     */
    static final class PreparedWrite {
        final File target;
        final File temporary;
        final long completeSize;
        boolean committed;

        PreparedWrite(File target, File temporary, long completeSize) {
            this.target = target;
            this.temporary = temporary;
            this.completeSize = completeSize;
        }
    }

    /**
     * Writes the complete versioned entry file through a temporary file and atomic replacement.
     */
    public long write(File target, byte[] keyBytes, byte[] payload) throws IOException {
        return write(target, keyBytes, payload, payload.length);
    }

    /**
     * Writes only the populated payload slice, allowing an oversized encoder buffer to transfer.
     */
    public long write(File target, byte[] keyBytes, byte[] payload, int payloadLength) throws IOException {
        PreparedWrite prepared = prepareWrite(target, keyBytes, payload, payloadLength);
        try {
            commitPreparedWrite(prepared);
            return prepared.completeSize;
        } finally {
            discardPreparedWrite(prepared);
        }
    }

    PreparedWrite prepareWrite(File target, byte[] keyBytes, byte[] payload, int payloadLength) throws IOException {
        if (target == null || keyBytes == null || payload == null
                || payloadLength < 0 || payloadLength > payload.length) {
            throw new IllegalArgumentException("Invalid encoded entry write");
        }
        long completeSize = completeFileSize(keyBytes, payloadLength);
        File temporary = new File(temporaryDirectory, "clorine-" + temporaryFileCounter.incrementAndGet() + ".tmp");
        try {
            writeTemporaryFile(temporary, keyBytes, payload, payloadLength, completeSize);
            return new PreparedWrite(target, temporary, completeSize);
        } catch (IOException | RuntimeException failure) {
            if (temporary.exists() && !temporary.delete()) {
                failure.addSuppressed(new IOException("Unable to remove incomplete cache temporary file: " + temporary.getName()));
            }
            throw failure;
        }
    }

    void commitPreparedWrite(PreparedWrite prepared) throws IOException {
        if (prepared == null || prepared.committed) {
            throw new IllegalStateException("Prepared cache write is not available");
        }
        replaceAtomically(prepared.temporary, prepared.target);
        prepared.committed = true;
    }

    void discardPreparedWrite(PreparedWrite prepared) {
        if (prepared != null && !prepared.committed && prepared.temporary.exists()) {
            prepared.temporary.delete();
        }
    }

    /**
     * Reads and validates an entry. Invalid-file cleanup and disk accounting belong to FileStore.
     */
    public PayloadBuffer readPayloadBuffer(File file, String key) throws IOException, InvalidFileException {
        try (FileInputStream input = new FileInputStream(file)) {
            return readAndValidateOpenStream(input, key);
        }
    }

    private static PayloadBuffer readAndValidateOpenStream(FileInputStream input, String requestedKey) throws IOException, InvalidFileException {
        byte[] buffer = READ_BUFFER.get();
        int total = 0;
        while (total < buffer.length) {
            int read = input.read(buffer, total, buffer.length - total);
            if (read < 0) {
                if (total < FIXED_FILE_BYTES + 1L) {
                    throw new InvalidFileException("Invalid cache file size");
                }
                return validateSmallFileBytes(buffer, total, requestedKey, total);
            }
            total += read;
        }

        // The file has filled the reusable buffer. Query its exact size on this open handle.
        long physicalLength = input.getChannel().size();
        if (physicalLength < FIXED_FILE_BYTES + 1L || physicalLength > FIXED_FILE_BYTES + 1024L + PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new InvalidFileException("Invalid cache file size");
        }
        if (physicalLength < total) {
            throw new InvalidFileException("Cache file changed size while being read");
        }
        if (physicalLength == total) {
            if (input.read() != -1) {
                throw new InvalidFileException("Trailing bytes in cache file");
            }
            return validateSmallFileBytes(buffer, total, requestedKey, physicalLength);
        }

        if (physicalLength <= SMALL_FILE_READ_BYTES) {
            int length = (int) physicalLength;
            final byte[] all;
            if (length <= DIRECT_READ_BUFFER_BYTES) {
                int capacity = buffer.length;
                while (capacity < length) {
                    capacity = Math.min(DIRECT_READ_BUFFER_BYTES, capacity * 2);
                }
                all = new byte[capacity];
                READ_BUFFER.set(all);
            } else {
                all = new byte[length];
            }
            System.arraycopy(buffer, 0, all, 0, total);
            readFully(input, all, total, length - total);
            if (input.read() != -1) {
                throw new InvalidFileException("Trailing bytes in cache file");
            }
            return validateSmallFileBytes(all, length, requestedKey, physicalLength);
        }

        // Preserve the bounded streaming path for large entries without reopening the path.
        InputStream combined = new SequenceInputStream(new ByteArrayInputStream(buffer, 0, total), new BufferedInputStream(input, 8192));
        return readAndValidateStream(combined, requestedKey, physicalLength);
    }

    /**
     * Validates a large entry incrementally, including its exact physical length and checksum.
     */
    private static PayloadBuffer readAndValidateStream(InputStream input, String requestedKey, long physicalLength) throws IOException, InvalidFileException {
        try (InputStream stream = input) {
            CRC32 checksum = new CRC32();
            int magic = readUnsignedByte(stream, checksum);
            if (magic != MAGIC) {
                throw new InvalidFileException("Invalid cache file magic");
            }
            int version = readIntLE(stream, checksum);
            if (version != FORMAT_VERSION) {
                throw new InvalidFileException("Unsupported cache file version");
            }
            int keyLength = readIntLE(stream, checksum);
            if (keyLength <= 0 || keyLength > 1024) {
                throw new InvalidFileException("Invalid cache key length");
            }
            byte[] keyBytes = new byte[keyLength];
            readFully(stream, keyBytes, checksum);
            String embeddedKey = decodeUtf8(keyBytes);
            if (!embeddedKey.equals(requestedKey)) {
                throw new InvalidFileException("Embedded cache key does not match requested key");
            }

            int payloadSize = readIntLE(stream, checksum);
            if (payloadSize < 0 || payloadSize > PayloadCodec.MAX_PAYLOAD_SIZE) {
                throw new InvalidFileException("Invalid payload size");
            }
            long expectedLength = FIXED_FILE_BYTES + keyLength + (long) payloadSize;
            if (physicalLength != expectedLength) {
                throw new InvalidFileException("Cache file length does not match its header");
            }

            byte[] payload = new byte[payloadSize];
            readFully(stream, payload, checksum);
            int storedChecksum = readIntLEWithoutChecksum(stream);
            if (stream.read() != -1) {
                throw new InvalidFileException("Trailing bytes in cache file");
            }
            if ((int) checksum.getValue() != storedChecksum) {
                throw new InvalidFileException("Cache file checksum mismatch");
            }
            return new PayloadBuffer(payload, 0, payload.length);
        }
    }

    /**
     * In-memory validation of a small file; returns a view into the original file buffer.
     */
    private static PayloadBuffer validateSmallFileBytes(byte[] all, int totalLength, String requestedKey, long physicalLength) throws IOException, InvalidFileException {
        if (totalLength != physicalLength) {
            throw new InvalidFileException("Cache file length does not match its header");
        }
        int magic = all[0] & 0xFF;
        if (magic != MAGIC) {
            throw new InvalidFileException("Invalid cache file magic");
        }
        int version = readIntLEBytes(all, 1);
        if (version != FORMAT_VERSION) {
            throw new InvalidFileException("Unsupported cache file version");
        }
        int keyLength = readIntLEBytes(all, 5);
        if (keyLength <= 0 || keyLength > 1024) {
            throw new InvalidFileException("Invalid cache key length");
        }

        int position = 9;
        if (position > totalLength - keyLength - 4) {
            throw new EOFException("Truncated cache file");
        }
        if (!matchesRequestedKey(all, position, keyLength, requestedKey)) {
            throw new InvalidFileException("Embedded cache key does not match requested key");
        }
        position += keyLength;

        int payloadSize = readIntLEBytes(all, position);
        position += 4;
        if (payloadSize < 0 || payloadSize > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new InvalidFileException("Invalid payload size");
        }
        long expectedLength = FIXED_FILE_BYTES + keyLength + (long) payloadSize;
        if (physicalLength != expectedLength) {
            throw new InvalidFileException("Cache file length does not match its header");
        }
        if ((long) position + payloadSize + 4L != totalLength) {
            throw new InvalidFileException("Trailing bytes in cache file");
        }

        // The checksum field is the final four bytes and is deliberately excluded.
        CRC32 checksum = new CRC32();
        checksum.update(all, 0, totalLength - 4);
        int storedChecksum = readIntLEBytes(all, totalLength - 4);
        if ((int) checksum.getValue() != storedChecksum) {
            throw new InvalidFileException("Cache file checksum mismatch");
        }
        return new PayloadBuffer(all, position, payloadSize);
    }

    private static boolean matchesRequestedKey(byte[] bytes, int offset, int length, String requestedKey) throws InvalidFileException {
        if (Utf8Codec.isAsciiBytes(bytes, offset, length)) {
            if (length != requestedKey.length()) {
                return false;
            }
            for (int i = 0; i < length; i++) {
                if ((bytes[offset + i] & 0xFF) != requestedKey.charAt(i)) {
                    return false;
                }
            }
            return true;
        }
        return decodeUtf8(bytes, offset, length).equals(requestedKey);
    }

    private static void readFully(InputStream input, byte[] bytes) throws IOException {
        readFully(input, bytes, bytes.length);
    }

    private static void readFully(InputStream input, byte[] bytes, int length) throws IOException {
        readFully(input, bytes, 0, length);
    }

    private static void readFully(InputStream input, byte[] bytes, int offset, int length) throws IOException {
        int end = offset + length;
        while (offset < end) {
            int read = input.read(bytes, offset, end - offset);
            if (read < 0) {
                throw new EOFException("Truncated cache file");
            }
            offset += read;
        }
    }

    private static int readIntLEBytes(byte[] bytes, int offset) {
        return (bytes[offset] & 0xFF) | ((bytes[offset + 1] & 0xFF) << 8) | ((bytes[offset + 2] & 0xFF) << 16) | ((bytes[offset + 3] & 0xFF) << 24);
    }

    private static int readUnsignedByte(InputStream input, CRC32 checksum) throws IOException {
        int value = input.read();
        if (value < 0) {
            throw new EOFException("Truncated cache file");
        }
        checksum.update(value);
        return value;
    }

    private static int readIntLE(InputStream input, CRC32 checksum) throws IOException {
        int b0 = readUnsignedByte(input, checksum);
        int b1 = readUnsignedByte(input, checksum);
        int b2 = readUnsignedByte(input, checksum);
        int b3 = readUnsignedByte(input, checksum);
        return b0 | (b1 << 8) | (b2 << 16) | (b3 << 24);
    }

    private static int readIntLEWithoutChecksum(InputStream input) throws IOException {
        int b0 = input.read();
        int b1 = input.read();
        int b2 = input.read();
        int b3 = input.read();
        if ((b0 | b1 | b2 | b3) < 0) {
            throw new EOFException("Truncated checksum");
        }
        return b0 | (b1 << 8) | (b2 << 16) | (b3 << 24);
    }

    private static void readFully(InputStream input, byte[] bytes, CRC32 checksum) throws IOException {
        int offset = 0;
        while (offset < bytes.length) {
            int read = input.read(bytes, offset, bytes.length - offset);
            if (read < 0) {
                throw new EOFException("Truncated cache file");
            }
            offset += read;
        }
        checksum.update(bytes, 0, bytes.length);
    }

    private static String decodeUtf8(byte[] bytes) throws InvalidFileException {
        return decodeUtf8(bytes, 0, bytes.length);
    }

    private static String decodeUtf8(byte[] bytes, int offset, int length) throws InvalidFileException {
        // ASCII bytes are always valid UTF-8; skip the strict decoder there.
        if (Utf8Codec.isAsciiBytes(bytes, offset, length)) {
            return new String(bytes, offset, length, StandardCharsets.UTF_8);
        }
        try {
            return Utf8Codec.decodeStrict(bytes, offset, length);
        } catch (java.nio.charset.CharacterCodingException e) {
            throw new InvalidFileException("Invalid UTF-8 cache key", e);
        }
    }

    private static void writeTemporaryFile(File file, byte[] keyBytes, byte[] payload, int payloadLength, long completeSize) throws IOException {
        CRC32 checksum = new CRC32();
        if (completeSize <= DIRECT_WRITE_BUFFER_BYTES) {
            int totalLength = (int) completeSize;
            byte[] buffer = WRITE_BUFFER.get();
            if (buffer.length < totalLength) {
                int newCapacity = buffer.length;
                while (newCapacity < totalLength) {
                    newCapacity = newCapacity > Integer.MAX_VALUE / 2 ? totalLength : newCapacity * 2;
                }
                buffer = new byte[newCapacity];
                WRITE_BUFFER.set(buffer);
            }

            int position = 0;
            buffer[position++] = (byte) MAGIC;
            putIntLE(buffer, position, FORMAT_VERSION);
            position += 4;
            putIntLE(buffer, position, keyBytes.length);
            position += 4;
            System.arraycopy(keyBytes, 0, buffer, position, keyBytes.length);
            position += keyBytes.length;
            putIntLE(buffer, position, payloadLength);
            position += 4;
            System.arraycopy(payload, 0, buffer, position, payloadLength);
            position += payloadLength;

            // One bulk CRC update; the checksum trailer is excluded from its own checksum.
            checksum.update(buffer, 0, position);
            putIntLE(buffer, position, (int) checksum.getValue());
            position += 4;

            try (FileOutputStream output = new FileOutputStream(file)) {
                output.write(buffer, 0, position);
            }
            return;
        }

        // Large payloads stream directly so no second full-size copy is needed.
        int headerLength = 13 + keyBytes.length;
        byte[] header = new byte[headerLength];
        header[0] = (byte) MAGIC;
        putIntLE(header, 1, FORMAT_VERSION);
        putIntLE(header, 5, keyBytes.length);
        System.arraycopy(keyBytes, 0, header, 9, keyBytes.length);
        putIntLE(header, 9 + keyBytes.length, payloadLength);

        checksum.update(header, 0, header.length);
        checksum.update(payload, 0, payloadLength);
        byte[] trailer = new byte[4];
        putIntLE(trailer, 0, (int) checksum.getValue());

        // No-sync durability tradeoff (redesign #3): close flushes to the OS page cache and
        // the atomic move still prevents partial files from becoming visible. The payload on
        // this branch is larger than the old 32 KiB buffer, so BufferedOutputStream allocated
        // a buffer that the payload write bypassed after flushing the header. Write the byte
        // arrays directly to avoid that per-entry allocation and retain the efficient array
        // write path; the measured heap-ByteBuffer gathering path was slower for these writes.
        try (FileOutputStream output = new FileOutputStream(file)) {
            output.write(header);
            output.write(payload, 0, payloadLength);
            output.write(trailer);
        }
    }

    private static void putIntLE(byte[] buffer, int offset, int value) {
        buffer[offset] = (byte) value;
        buffer[offset + 1] = (byte) (value >>> 8);
        buffer[offset + 2] = (byte) (value >>> 16);
        buffer[offset + 3] = (byte) (value >>> 24);
    }

    private static void replaceAtomically(File temporary, File target) throws IOException {
        try {
            Files.move(temporary.toPath(), target.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(temporary.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING);
        }
    }

    public String keyForEntryFile(File file, long knownLength) {
        if (file == null || !file.getName().endsWith(".clor") || knownLength < FIXED_FILE_BYTES + 1L) {
            return null;
        }
        try (FileInputStream input = new FileInputStream(file)) {
            byte[] fixedHeader = new byte[9];
            readFully(input, fixedHeader);
            if ((fixedHeader[0] & 0xFF) != MAGIC || readIntLEBytes(fixedHeader, 1) != FORMAT_VERSION) {
                return null;
            }
            int keyLength = readIntLEBytes(fixedHeader, 5);
            if (keyLength <= 0 || keyLength > 1024 || keyLength > knownLength - FIXED_FILE_BYTES) {
                return null;
            }
            byte[] keyBytes = new byte[keyLength];
            readFully(input, keyBytes);
            String key;
            try {
                key = decodeUtf8(keyBytes);
            } catch (InvalidFileException e) {
                return null;
            }
            return fileForKey(keyBytes).getName().equals(file.getName()) ? key : null;
        } catch (IOException e) {
            return null;
        }
    }

    private static final ThreadLocal<MessageDigest> SHA_256 = new ThreadLocal<MessageDigest>() {
        @Override
        protected MessageDigest initialValue() {
            try {
                return MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("SHA-256 is required by the Java platform", e);
            }
        }
    };

    private static final char[] HEX_ALPHABET = "0123456789abcdef".toCharArray();

    private static String sha256Hex(byte[] value) {
        MessageDigest digest = SHA_256.get();
        digest.reset();
        byte[] bytes = digest.digest(value);
        char[] hex = new char[bytes.length * 2];
        for (int i = 0; i < bytes.length; i++) {
            int unsigned = bytes[i] & 0xFF;
            hex[i * 2] = HEX_ALPHABET[unsigned >>> 4];
            hex[i * 2 + 1] = HEX_ALPHABET[unsigned & 0x0F];
        }
        return new String(hex);
    }

    /**
     * Payload slice; small-file backing storage is a thread-local scratch buffer.
     */
    public static final class PayloadBuffer {
        public final byte[] data;
        public final int offset;
        public final int length;

        public PayloadBuffer(byte[] data, int offset, int length) {
            this.data = data;
            this.offset = offset;
            this.length = length;
        }
    }

    public static final class InvalidFileException extends Exception {
        @Serial
        private static final long serialVersionUID = 1L;

        public InvalidFileException(String message) {
            super(message);
        }

        public InvalidFileException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}

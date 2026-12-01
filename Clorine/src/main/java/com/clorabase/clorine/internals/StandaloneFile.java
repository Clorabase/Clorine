package com.clorabase.clorine.internals;

import com.clorabase.clorine.CacheException;
import com.clorabase.clorine.codecs.PayloadCodec;
import com.clorabase.clorine.codecs.StandaloneCodec;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.RandomAccessFile;
import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32;

/** Atomic persistence for the global standalone-value namespace. */
public final class StandaloneFile {
    private static final int MAGIC = 0x434C4F52; // CLOR
    private static final int FORMAT_VERSION = 1;
    private static final int HEADER_BYTES = 12;
    private static final int CHECKSUM_BYTES = 4;
    private static final int PATCH_MAGIC = 0x434C504A; // CLPJ
    private static final int PATCH_VERSION = 1;
    private static final int PATCH_JOURNAL_FIXED_BYTES = 28;
    private static final int[][] CRC_BYTE_SHIFT_MATRICES = buildCrcByteShiftMatrices();
    private static final AtomicLong TEMP_COUNTER = new AtomicLong();

    private final File target;
    private final File patchJournal;
    private final File temporaryDirectory;

    public StandaloneFile(File rootDirectory, File temporaryDirectory) {
        if (rootDirectory == null || temporaryDirectory == null) {
            throw new IllegalArgumentException("Standalone file directories must not be null");
        }
        this.target = new File(rootDirectory, "standalone.clor");
        this.patchJournal = new File(rootDirectory, "standalone.clor.patch");
        this.temporaryDirectory = temporaryDirectory;
    }

    public Map<String, Object> read() throws IOException {
        return readSnapshot().values();
    }

    /**
     * Reads and validates one snapshot while retaining its exact on-disk payload bytes. The raw
     * payload is needed for byte offsets: re-encoding a decoded map can change key order in files
     * created by older writers, even though the logical values and total encoded size are equal.
     */
    public Snapshot readSnapshot() throws IOException {
        byte[] payload = readEncodedPayload();
        try {
            StandaloneCodec.DecodedSnapshot decoded = StandaloneCodec.decodeIndexedMap(payload);
            return new Snapshot(decoded.values, payload, decoded.valueRanges);
        } catch (CacheException e) {
            throw new IOException("Invalid standalone.clor payload", e);
        } catch (RuntimeException e) {
            throw new IOException("Invalid standalone.clor payload", e);
        }
    }

    private byte[] readEncodedPayload() throws IOException {
        recoverInterruptedPatch();
        if (!target.exists()) {
            return new byte[] { 0, 0, 0, 0 };
        }
        long fileLength = target.length();
        if (fileLength < HEADER_BYTES + CHECKSUM_BYTES
                || fileLength > HEADER_BYTES + (long) PayloadCodec.MAX_PAYLOAD_SIZE + CHECKSUM_BYTES) {
            throw new IOException("Invalid standalone.clor file size");
        }

        try (FileInputStream fileInput = new FileInputStream(target);
             DataInputStream input = new DataInputStream(fileInput)) {
            byte[] header = new byte[HEADER_BYTES];
            input.readFully(header);
            DataInputStream headerInput = new DataInputStream(new ByteArrayInputStream(header));
            int magic = headerInput.readInt();
            int version = headerInput.readInt();
            int payloadLength = headerInput.readInt();
            if (magic != MAGIC) throw new IOException("Invalid standalone.clor magic");
            if (version != FORMAT_VERSION) throw new IOException("Unsupported standalone.clor version");
            if (payloadLength < 0 || payloadLength > PayloadCodec.MAX_PAYLOAD_SIZE
                    || fileLength != HEADER_BYTES + (long) payloadLength + CHECKSUM_BYTES) {
                throw new IOException("Invalid standalone.clor payload length");
            }

            byte[] payload = new byte[payloadLength];
            input.readFully(payload);
            int checksum = input.readInt();
            if (input.read() != -1) throw new IOException("Trailing bytes in standalone.clor file");

            CRC32 crc = new CRC32();
            crc.update(header);
            crc.update(payload);
            if ((int) crc.getValue() != checksum) {
                throw new IOException("standalone.clor checksum mismatch");
            }
            return payload;
        } catch (IOException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new IOException("Invalid standalone.clor file", e);
        }
    }

    /** A validated logical map together with its exact encoded payload. */
    public static final class Snapshot {
        private final Map<String, Object> values;
        private final byte[] payload;
        private final Map<String, StandaloneCodec.EncodedValueRange> valueRanges;

        private Snapshot(Map<String, Object> values, byte[] payload,
                         Map<String, StandaloneCodec.EncodedValueRange> valueRanges) {
            this.values = values;
            this.payload = payload;
            this.valueRanges = valueRanges;
        }

        public Map<String, Object> values() {
            return values;
        }

        public byte[] payload() {
            return payload.clone();
        }

        public int payloadLength() {
            return payload.length;
        }

        public Map<String, StandaloneCodec.EncodedValueRange> valueRanges() {
            return valueRanges;
        }
    }

    /** Writes a complete snapshot through a synced temporary file and atomic replacement. */
    public void write(Map<String, ?> values) throws IOException {
        writeEncoded(StandaloneCodec.encodeMap(values));
    }

    /** Writes a previously validated StandaloneCodec payload without encoding it again. */
    public void writeEncoded(byte[] payload) throws IOException {
        recoverInterruptedPatch();
        if (payload == null || payload.length > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new IOException("Invalid standalone payload size");
        }
        byte[] header = createHeader(payload.length);
        CRC32 crc = new CRC32();
        crc.update(header);
        crc.update(payload);
        byte[] trailer = new byte[CHECKSUM_BYTES];
        putIntBigEndian(trailer, 0, (int) crc.getValue());

        File temporary = new File(temporaryDirectory,
                "standalone-" + TEMP_COUNTER.incrementAndGet() + ".tmp");
        boolean replaced = false;
        try {
            try (FileOutputStream fileOutput = new FileOutputStream(temporary)) {
                fileOutput.write(header);
                fileOutput.write(payload);
                fileOutput.write(trailer);
                fileOutput.getFD().sync();
            }
            try {
                Files.move(temporary.toPath(), target.toPath(),
                        StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temporary.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING);
            }
            replaced = true;
        } finally {
            if (!replaced && temporary.exists() && !temporary.delete()) {
                temporary.deleteOnExit();
            }
        }
    }

    public void clear() throws IOException {
        recoverInterruptedPatch();
        if (target.exists() && !target.delete()) {
            throw new IOException("Unable to delete standalone.clor");
        }
    }

    /**
     * Patches one already-encoded top-level value when its encoded length is unchanged.
     * The existing v1 snapshot format is retained. The global CRC is adjusted algebraically
     * using the old/new value bytes, without rereading the unchanged payload. An undo journal
     * restores the previous value and checksum if the patch is interrupted.
     */
    public void updateValueInPlace(byte[] encodedValue, int payloadLength, int valueOffset)
            throws IOException {
        if (encodedValue == null || encodedValue.length == 0
                || payloadLength < 0 || payloadLength > PayloadCodec.MAX_PAYLOAD_SIZE
                || valueOffset < 0 || (long) valueOffset + encodedValue.length > payloadLength) {
            throw new IOException("Invalid standalone in-place update range");
        }
        recoverInterruptedPatch();
        long expectedFileLength = completeFileSize(payloadLength);
        if (!target.isFile() || target.length() != expectedFileLength) {
            throw new IOException("Standalone snapshot changed before in-place update");
        }

        byte[] expectedHeader = createHeader(payloadLength);
        byte[] oldValue = new byte[encodedValue.length];
        byte[] checksumBytes = new byte[CHECKSUM_BYTES];
        int oldChecksum;
        try {
            try (RandomAccessFile file = new RandomAccessFile(target, "rw")) {
                byte[] existingHeader = new byte[HEADER_BYTES];
                file.seek(0L);
                file.readFully(existingHeader);
                if (!sameBytes(expectedHeader, existingHeader)) {
                    throw new IOException("Standalone snapshot header changed before in-place update");
                }
                file.seek(HEADER_BYTES + (long) valueOffset);
                file.readFully(oldValue);
                file.seek(expectedFileLength - CHECKSUM_BYTES);
                file.readFully(checksumBytes);
                oldChecksum = readIntBigEndian(checksumBytes, 0);

                if (sameBytes(oldValue, encodedValue)) {
                    return;
                }

                CRC32 oldValueCrc = new CRC32();
                oldValueCrc.update(oldValue);
                CRC32 replacementValueCrc = new CRC32();
                replacementValueCrc.update(encodedValue);
                long suffixLength = payloadLength - (long) valueOffset - encodedValue.length;
                int checksumDelta = shiftCrc32(
                        (int) (oldValueCrc.getValue() ^ replacementValueCrc.getValue()), suffixLength);
                int replacementChecksum = oldChecksum ^ checksumDelta;
                putIntBigEndian(checksumBytes, 0, replacementChecksum);

                // Keep the target open across old-byte capture and patching. The durable undo
                // record is installed before modifying the target, preserving rollback semantics.
                writePatchJournal(expectedFileLength, valueOffset, oldValue, oldChecksum);
                file.seek(HEADER_BYTES + (long) valueOffset);
                file.write(encodedValue);
                file.seek(expectedFileLength - CHECKSUM_BYTES);
                file.write(checksumBytes);
                file.getFD().sync();
            }
        } catch (IOException writeFailure) {
            try {
                recoverInterruptedPatch();
            } catch (IOException recoveryFailure) {
                writeFailure.addSuppressed(recoveryFailure);
            }
            throw writeFailure;
        }

        try {
            Files.delete(patchJournal.toPath());
            syncDirectory(patchJournal.getParentFile());
        } catch (IOException cleanupFailure) {
            // If journal retirement is not durable, restore the old bytes before reporting failure.
            try {
                recoverInterruptedPatch();
            } catch (IOException recoveryFailure) {
                cleanupFailure.addSuppressed(recoveryFailure);
            }
            throw cleanupFailure;
        }
    }


    /**
     * Advances a standard CRC-32 difference through a suffix of unchanged bytes. CRC is linear
     * over GF(2), so replacing an equal-length segment changes the whole-file checksum by the
     * shifted XOR of the old and new segment checksums. This avoids rereading the full snapshot.
     */
    private static int[][] buildCrcByteShiftMatrices() {
        // The first matrix advances a CRC difference by one zero byte. Each subsequent
        // matrix is the square of the preceding one and therefore advances by 2^power bytes.
        int[] oneBit = new int[32];
        oneBit[0] = 0xEDB88320;
        int row = 1;
        for (int index = 1; index < 32; index++) {
            oneBit[index] = row;
            row <<= 1;
        }
        int[] twoBits = new int[32];
        int[] fourBits = new int[32];
        gf2MatrixSquare(twoBits, oneBit);
        gf2MatrixSquare(fourBits, twoBits);
        int[][] matrices = new int[64 - Long.numberOfLeadingZeros(PayloadCodec.MAX_PAYLOAD_SIZE)][32];
        gf2MatrixSquare(matrices[0], fourBits); // Eight bits = one byte.
        for (int power = 1; power < matrices.length; power++) {
            gf2MatrixSquare(matrices[power], matrices[power - 1]);
        }
        return matrices;
    }

    private static int shiftCrc32(int crc, long suffixLength) {
        int power = 0;
        while (suffixLength > 0L) {
            if ((suffixLength & 1L) != 0L) {
                crc = gf2MatrixTimes(CRC_BYTE_SHIFT_MATRICES[power], crc);
            }
            suffixLength >>>= 1;
            power++;
        }
        return crc;
    }

    private static int gf2MatrixTimes(int[] matrix, int vector) {
        int sum = 0;
        int index = 0;
        while (vector != 0) {
            if ((vector & 1) != 0) {
                sum ^= matrix[index];
            }
            vector >>>= 1;
            index++;
        }
        return sum;
    }

    private static void gf2MatrixSquare(int[] square, int[] matrix) {
        for (int index = 0; index < 32; index++) {
            square[index] = gf2MatrixTimes(matrix, matrix[index]);
        }
    }

    /** Restores the old value and checksum from a committed undo journal, if one exists. */
    private void recoverInterruptedPatch() throws IOException {
        if (!patchJournal.isFile()) {
            return;
        }
        long journalLength = patchJournal.length();
        if (journalLength < PATCH_JOURNAL_FIXED_BYTES + CHECKSUM_BYTES
                || journalLength > PATCH_JOURNAL_FIXED_BYTES + CHECKSUM_BYTES + PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new IOException("Invalid standalone patch journal size");
        }
        byte[] journal = Files.readAllBytes(patchJournal.toPath());

        int journalBodyLength = journal.length - CHECKSUM_BYTES;
        CRC32 journalCrc = new CRC32();
        journalCrc.update(journal, 0, journalBodyLength);
        try (DataInputStream input = new DataInputStream(
                new ByteArrayInputStream(journal, 0, journalBodyLength))) {
            int magic = input.readInt();
            int version = input.readInt();
            long fileLength = input.readLong();
            int valueOffset = input.readInt();
            int valueLength = input.readInt();
            int previousChecksum = input.readInt();
            if (magic != PATCH_MAGIC || version != PATCH_VERSION
                    || fileLength < HEADER_BYTES + CHECKSUM_BYTES
                    || fileLength > HEADER_BYTES + (long) PayloadCodec.MAX_PAYLOAD_SIZE + CHECKSUM_BYTES
                    || valueOffset < 0 || valueLength <= 0
                    || (long) valueOffset + valueLength > fileLength - HEADER_BYTES - CHECKSUM_BYTES
                    || valueLength != input.available()) {
                throw new IOException("Invalid standalone patch journal metadata");
            }
            byte[] previousValue = new byte[valueLength];
            input.readFully(previousValue);
            int storedJournalChecksum = readIntBigEndian(journal, journalBodyLength);
            if ((int) journalCrc.getValue() != storedJournalChecksum) {
                throw new IOException("Standalone patch journal checksum mismatch");
            }
            if (!target.isFile() || target.length() != fileLength) {
                throw new IOException("Standalone patch journal does not match the current snapshot");
            }
            try (RandomAccessFile file = new RandomAccessFile(target, "rw")) {
                file.seek(HEADER_BYTES + (long) valueOffset);
                file.write(previousValue);
                file.seek(fileLength - CHECKSUM_BYTES);
                byte[] checksumBytes = new byte[CHECKSUM_BYTES];
                putIntBigEndian(checksumBytes, 0, previousChecksum);
                file.write(checksumBytes);
                file.getFD().sync();
            }
        }
        Files.delete(patchJournal.toPath());
        syncDirectory(patchJournal.getParentFile());
    }

    private void writePatchJournal(long fileLength, int valueOffset, byte[] previousValue,
                                   int previousChecksum) throws IOException {
        byte[] journalBytes = new byte[PATCH_JOURNAL_FIXED_BYTES + previousValue.length + CHECKSUM_BYTES];
        putIntBigEndian(journalBytes, 0, PATCH_MAGIC);
        putIntBigEndian(journalBytes, 4, PATCH_VERSION);
        putLongBigEndian(journalBytes, 8, fileLength);
        putIntBigEndian(journalBytes, 16, valueOffset);
        putIntBigEndian(journalBytes, 20, previousValue.length);
        putIntBigEndian(journalBytes, 24, previousChecksum);
        System.arraycopy(previousValue, 0, journalBytes, PATCH_JOURNAL_FIXED_BYTES, previousValue.length);
        CRC32 crc = new CRC32();
        crc.update(journalBytes, 0, PATCH_JOURNAL_FIXED_BYTES + previousValue.length);
        putIntBigEndian(journalBytes, PATCH_JOURNAL_FIXED_BYTES + previousValue.length, (int) crc.getValue());

        File temporary = new File(temporaryDirectory,
                "standalone-patch-" + TEMP_COUNTER.incrementAndGet() + ".tmp");
        boolean installed = false;
        try {
            try (FileOutputStream output = new FileOutputStream(temporary)) {
                output.write(journalBytes);
                output.getFD().sync();
            }
            try {
                Files.move(temporary.toPath(), patchJournal.toPath(),
                        StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temporary.toPath(), patchJournal.toPath(), StandardCopyOption.REPLACE_EXISTING);
            }
            installed = true;
            syncDirectory(patchJournal.getParentFile());
        } finally {
            if (!installed && temporary.exists() && !temporary.delete()) {
                temporary.deleteOnExit();
            }
        }
    }

    /** Best-effort directory metadata sync; some supported platforms do not allow opening directories. */
    private static void syncDirectory(File directory) {
        if (directory == null) return;
        try (FileChannel channel = FileChannel.open(directory.toPath(), StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException | UnsupportedOperationException | SecurityException ignored) {
            // File data itself is synchronously written. Directory fsync is not portable in Java.
        }
    }

    private static byte[] createHeader(int payloadLength) {
        byte[] header = new byte[HEADER_BYTES];
        putIntBigEndian(header, 0, MAGIC);
        putIntBigEndian(header, 4, FORMAT_VERSION);
        putIntBigEndian(header, 8, payloadLength);
        return header;
    }

    private static boolean sameBytes(byte[] first, byte[] second) {
        if (first.length != second.length) return false;
        for (int i = 0; i < first.length; i++) {
            if (first[i] != second[i]) return false;
        }
        return true;
    }

    private static int readIntBigEndian(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xFF) << 24)
                | ((bytes[offset + 1] & 0xFF) << 16)
                | ((bytes[offset + 2] & 0xFF) << 8)
                | (bytes[offset + 3] & 0xFF);
    }

    public boolean exists() {
        return target.isFile();
    }

    public long length() {
        return target.length();
    }

    private static void putIntBigEndian(byte[] target, int offset, int value) {
        target[offset] = (byte) (value >>> 24);
        target[offset + 1] = (byte) (value >>> 16);
        target[offset + 2] = (byte) (value >>> 8);
        target[offset + 3] = (byte) value;
    }

    private static void putLongBigEndian(byte[] target, int offset, long value) {
        putIntBigEndian(target, offset, (int) (value >>> 32));
        putIntBigEndian(target, offset + 4, (int) value);
    }

    public static long completeFileSize(int payloadLength) {
        return HEADER_BYTES + (long) payloadLength + CHECKSUM_BYTES;
    }
}

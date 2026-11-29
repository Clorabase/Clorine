package com.clorabase.clorine.internals;

import com.clorabase.clorine.CacheException;
import com.clorabase.clorine.codecs.PayloadCodec;
import com.clorabase.clorine.codecs.StandaloneCodec;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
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
    private static final AtomicLong TEMP_COUNTER = new AtomicLong();

    private final File target;
    private final File temporaryDirectory;

    public StandaloneFile(File rootDirectory, File temporaryDirectory) {
        if (rootDirectory == null || temporaryDirectory == null) {
            throw new IllegalArgumentException("Standalone file directories must not be null");
        }
        this.target = new File(rootDirectory, "standalone.clor");
        this.temporaryDirectory = temporaryDirectory;
    }

    public Map<String, Object> read() throws IOException {
        if (!target.exists()) {
            return new java.util.LinkedHashMap<String, Object>();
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
            return StandaloneCodec.decodeMap(payload);
        } catch (CacheException e) {
            throw new IOException("Invalid standalone.clor payload", e);
        } catch (IOException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new IOException("Invalid standalone.clor file", e);
        }
    }

    /** Writes a complete snapshot through a synced temporary file and atomic replacement. */
    public void write(Map<String, ?> values) throws IOException {
        writeEncoded(StandaloneCodec.encodeMap(values));
    }

    /** Writes a previously validated StandaloneCodec payload without encoding it again. */
    public void writeEncoded(byte[] payload) throws IOException {
        if (payload == null || payload.length > PayloadCodec.MAX_PAYLOAD_SIZE) {
            throw new IOException("Invalid standalone payload size");
        }
        ByteArrayOutputStream headerBytes = new ByteArrayOutputStream(HEADER_BYTES);
        DataOutputStream headerOutput = new DataOutputStream(headerBytes);
        headerOutput.writeInt(MAGIC);
        headerOutput.writeInt(FORMAT_VERSION);
        headerOutput.writeInt(payload.length);
        headerOutput.flush();
        byte[] header = headerBytes.toByteArray();
        CRC32 crc = new CRC32();
        crc.update(header);
        crc.update(payload);

        File temporary = new File(temporaryDirectory,
                "standalone-" + TEMP_COUNTER.incrementAndGet() + ".tmp");
        boolean replaced = false;
        try {
            try (FileOutputStream fileOutput = new FileOutputStream(temporary)) {
                fileOutput.write(header);
                fileOutput.write(payload);
                DataOutputStream checksumOutput = new DataOutputStream(fileOutput);
                checksumOutput.writeInt((int) crc.getValue());
                checksumOutput.flush();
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
        if (target.exists() && !target.delete()) {
            throw new IOException("Unable to delete standalone.clor");
        }
    }

    public boolean exists() {
        return target.isFile();
    }

    public long length() {
        return target.length();
    }

    public static long completeFileSize(int payloadLength) {
        return HEADER_BYTES + (long) payloadLength + CHECKSUM_BYTES;
    }
}

package com.clorabase.clorine.internals;

import com.clorabase.clorine.codecs.StandaloneCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.zip.CRC32;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Deterministic persistence fault-state tests. They materialize the on-disk states that can be
 * left by process termination at the persistence protocol's commit boundaries.
 */
class PersistenceCrashRecoveryTest {
    @TempDir
    File temporaryRoot;

    @Test
    void abandonedPojoReplacementTemporaryFileIsDiscardedAndPreviousEntrySurvives() throws Exception {
        File root = new File(temporaryRoot, "pojo-abandoned-write");
        File entries = new File(root, "entries");
        File temporary = new File(root, "temporary");
        assertTrue(entries.mkdirs());
        assertTrue(temporary.mkdirs());

        EntryFileIO originalWriter = new EntryFileIO(entries, temporary);
        byte[] key = "crash:key".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] previousPayload = new byte[] { 1, 2, 3, 4, 5 };
        byte[] replacementPayload = new byte[1024 * 1024];
        Arrays.fill(replacementPayload, (byte) 0x5A);
        File target = originalWriter.fileForKey(key);
        originalWriter.write(target, key, previousPayload);

        EntryFileIO.PreparedWrite abandoned = originalWriter.prepareWrite(
                target, key, replacementPayload, replacementPayload.length);
        assertTrue(abandoned.temporary.exists());
        assertTrue(abandoned.temporary.length() > replacementPayload.length,
                "the prepared temporary file must contain a complete entry envelope");

        // A new FileStore instance models startup after the writer process stopped before commit.
        new FileStore(root);
        assertFalse(abandoned.temporary.exists(), "startup must discard abandoned temporary files");

        EntryFileIO restarted = new EntryFileIO(entries, temporary);
        EntryFileIO.PayloadBuffer restored = restarted.readPayloadBuffer(target, "crash:key");
        assertArrayEquals(previousPayload,
                Arrays.copyOfRange(restored.data, restored.offset, restored.offset + restored.length));
    }

    @Test
    void standaloneRecoveryRollsBackACompletedPatchWhenJournalWasNotRetired() throws Exception {
        StandaloneFixture fixture = createStandaloneFixture("standalone-completed-patch");
        byte[] originalFile = Files.readAllBytes(fixture.target.toPath());
        // Use a same-length standalone value encoding for the patch target.
        byte[] replacement = StandaloneCodec.encodeValueBytes(filledBytes(512, (byte) 0x44));
        assertEquals(fixture.oldValue.length, replacement.length);

        installUndoJournal(fixture, originalFile);
        byte[] committedReplacement = originalFile.clone();
        System.arraycopy(replacement, 0, committedReplacement,
                StandaloneFileHeader.BYTES + fixture.valueOffset, replacement.length);
        updateFileChecksum(committedReplacement);
        Files.write(fixture.target.toPath(), committedReplacement);

        StandaloneFile.Snapshot recovered = fixture.standaloneFile.readSnapshot();
        assertFalse(fixture.journal.exists(), "successful recovery must retire the undo journal");
        assertArrayEquals(fixture.originalValue,
                (byte[]) recovered.values().get("patch-target"));
        assertArrayEquals(originalFile, Files.readAllBytes(fixture.target.toPath()),
                "recovery must restore the exact previous snapshot bytes");
    }

    @Test
    void standaloneRecoveryRestoresPartiallyOverwrittenValueAndOriginalChecksum() throws Exception {
        StandaloneFixture fixture = createStandaloneFixture("standalone-partial-patch");
        byte[] originalFile = Files.readAllBytes(fixture.target.toPath());
        installUndoJournal(fixture, originalFile);

        byte[] interruptedFile = originalFile.clone();
        int absoluteValueOffset = StandaloneFileHeader.BYTES + fixture.valueOffset;
        int partialLength = Math.max(1, fixture.oldValue.length / 2);
        Arrays.fill(interruptedFile, absoluteValueOffset,
                absoluteValueOffset + partialLength, (byte) 0x33);
        // Deliberately leave the previous checksum trailer in place, as a crash can occur
        // after a value write but before the checksum replacement has completed.
        Files.write(fixture.target.toPath(), interruptedFile);

        StandaloneFile.Snapshot recovered = fixture.standaloneFile.readSnapshot();
        assertArrayEquals(fixture.originalValue,
                (byte[]) recovered.values().get("patch-target"));
        assertArrayEquals(originalFile, Files.readAllBytes(fixture.target.toPath()));
        assertFalse(fixture.journal.exists());
    }

    @Test
    void standaloneRecoveryIsIdempotentWhenAnEarlierRecoveryWasInterrupted() throws Exception {
        StandaloneFixture fixture = createStandaloneFixture("standalone-repeat-recovery");
        byte[] originalFile = Files.readAllBytes(fixture.target.toPath());
        installUndoJournal(fixture, originalFile);

        byte[] interruptedFile = originalFile.clone();
        Arrays.fill(interruptedFile,
                StandaloneFileHeader.BYTES + fixture.valueOffset,
                StandaloneFileHeader.BYTES + fixture.valueOffset + fixture.oldValue.length,
                (byte) 0x29);
        Files.write(fixture.target.toPath(), interruptedFile);

        // First startup completes rollback and retires the journal.
        assertArrayEquals(fixture.originalValue,
                (byte[]) fixture.standaloneFile.readSnapshot().values().get("patch-target"));

        // Re-install the same valid undo record to model a crash after restoring the target but
        // before deleting the journal. Replaying the rollback must remain harmless.
        Files.write(fixture.journal.toPath(), fixture.journalBytes);
        assertArrayEquals(fixture.originalValue,
                (byte[]) fixture.standaloneFile.readSnapshot().values().get("patch-target"));
        assertArrayEquals(originalFile, Files.readAllBytes(fixture.target.toPath()));
        assertFalse(fixture.journal.exists());
    }

    @Test
    void invalidStandaloneUndoJournalFailsClosedWithoutChangingTarget() throws Exception {
        StandaloneFixture fixture = createStandaloneFixture("standalone-invalid-journal");
        byte[] originalFile = Files.readAllBytes(fixture.target.toPath());
        installUndoJournal(fixture, originalFile);
        byte[] corruptJournal = fixture.journalBytes.clone();
        corruptJournal[corruptJournal.length - 1] ^= 0x40;
        Files.write(fixture.journal.toPath(), corruptJournal);

        assertThrows(IOException.class, fixture.standaloneFile::readSnapshot);
        assertArrayEquals(originalFile, Files.readAllBytes(fixture.target.toPath()),
                "invalid journal contents must never be applied to the target");
        assertTrue(fixture.journal.exists(), "invalid recovery evidence must be retained for diagnosis");
    }

    private StandaloneFixture createStandaloneFixture(String name) throws Exception {
        File root = new File(temporaryRoot, name);
        File temporary = new File(root, "temporary");
        assertTrue(root.mkdirs());
        assertTrue(temporary.mkdirs());

        byte[] originalValue = filledBytes(512, (byte) 0x17);
        Map<String, Object> values = new LinkedHashMap<String, Object>();
        values.put("patch-target", originalValue);
        values.put("stable", "unchanged");
        StandaloneFile standaloneFile = new StandaloneFile(root, temporary);
        standaloneFile.write(values);
        StandaloneFile.Snapshot snapshot = standaloneFile.readSnapshot();
        StandaloneCodec.EncodedValueRange range = snapshot.valueRanges().get("patch-target");
        assertNotNull(range);
        byte[] oldPayload = snapshot.payload();
        byte[] oldValue = Arrays.copyOfRange(oldPayload, range.offset, range.offset + range.length);
        return new StandaloneFixture(root, standaloneFile, originalValue, oldValue,
                range.offset, new File(root, "standalone.clor"), new File(root, "standalone.clor.patch"));
    }

    private static void installUndoJournal(StandaloneFixture fixture, byte[] originalFile) throws Exception {
        int previousChecksum = readIntBigEndian(originalFile, originalFile.length - 4);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(28 + fixture.oldValue.length + 4);
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeInt(0x434C504A); // CLPJ
            output.writeInt(1);
            output.writeLong(originalFile.length);
            output.writeInt(fixture.valueOffset);
            output.writeInt(fixture.oldValue.length);
            output.writeInt(previousChecksum);
            output.write(fixture.oldValue);
            byte[] journalBody = bytes.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(journalBody);
            output.writeInt((int) crc.getValue());
        }
        fixture.journalBytes = bytes.toByteArray();
        Files.write(fixture.journal.toPath(), fixture.journalBytes);
    }

    private static void updateFileChecksum(byte[] fileBytes) {
        CRC32 crc = new CRC32();
        crc.update(fileBytes, 0, fileBytes.length - 4);
        putIntBigEndian(fileBytes, fileBytes.length - 4, (int) crc.getValue());
    }

    private static int readIntBigEndian(byte[] bytes, int offset) {
        return ((bytes[offset] & 0xFF) << 24)
                | ((bytes[offset + 1] & 0xFF) << 16)
                | ((bytes[offset + 2] & 0xFF) << 8)
                | (bytes[offset + 3] & 0xFF);
    }

    private static void putIntBigEndian(byte[] bytes, int offset, int value) {
        bytes[offset] = (byte) (value >>> 24);
        bytes[offset + 1] = (byte) (value >>> 16);
        bytes[offset + 2] = (byte) (value >>> 8);
        bytes[offset + 3] = (byte) value;
    }

    private static byte[] filledBytes(int length, byte value) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, value);
        return bytes;
    }

    private static final class StandaloneFixture {
        final File root;
        final StandaloneFile standaloneFile;
        final byte[] originalValue;
        final byte[] oldValue;
        final int valueOffset;
        final File target;
        final File journal;
        byte[] journalBytes;

        StandaloneFixture(File root, StandaloneFile standaloneFile, byte[] originalValue,
                          byte[] oldValue, int valueOffset, File target, File journal) {
            this.root = root;
            this.standaloneFile = standaloneFile;
            this.originalValue = originalValue;
            this.oldValue = oldValue;
            this.valueOffset = valueOffset;
            this.target = target;
            this.journal = journal;
        }
    }

    private static final class StandaloneFileHeader {
        static final int BYTES = 12;
    }
}

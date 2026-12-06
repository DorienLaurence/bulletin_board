package raft;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.Objects;
import java.util.zip.CRC32C;

public final class RaftStateStore implements AutoCloseable {

    private static final int MAGIC = 0x52414653; // "RAFS"
    private static final int VERSION = 1;

    private final Path path;

    private long currentTerm;
    private int votedFor;

    public RaftStateStore(Path path) throws IOException {
        this.path = Objects.requireNonNull(path);

        Path parent = path.toAbsolutePath().getParent();

        if (parent != null) {
            Files.createDirectories(parent);
        }

        if (Files.exists(path)) {
            load();
        } else {
            currentTerm = 0;
            votedFor = -1;
            save();
        }
    }

    public synchronized long currentTerm() {
        return currentTerm;
    }

    public synchronized int votedFor() {
        return votedFor;
    }

    public synchronized void setCurrentTerm(long newTerm) throws IOException {

        if (newTerm < currentTerm) {
            throw new IllegalArgumentException("Term cannot decrease from " + currentTerm + " to " + newTerm);
        }

        if (newTerm == currentTerm) {
            return;
        }

        long oldTerm = currentTerm;
        int oldVotedFor = votedFor;

        currentTerm = newTerm;
        votedFor = -1;

        try {
            save();
        } catch (IOException e) {
            currentTerm = oldTerm;
            votedFor = oldVotedFor;
            throw e;
        }
    }


    public synchronized void setVotedFor(int candidateId) throws IOException {

        if (candidateId < 0) {
            throw new IllegalArgumentException("Candidate ID must be non-negative");
        }

        if (votedFor != -1 && votedFor != candidateId) {
            throw new IllegalStateException("Already voted for candidate " + votedFor + " in term " + currentTerm);
        }

        if (votedFor == candidateId) {
            return;
        }

        int oldVotedFor = votedFor;
        votedFor = candidateId;

        try {
            save();
        } catch (IOException e) {
            votedFor = oldVotedFor;
            throw e;
        }
    }

    private void load() throws IOException {

        byte[] file = Files.readAllBytes(path);

        // 4 magic + 4 version + 8 term + 4 votedFor + 4 CRC
        int expectedLength = 24;

        if (file.length != expectedLength) {
            throw new IOException("Invalid Raft state file length: " + file.length);
        }

        ByteBuffer buffer = ByteBuffer.wrap(file);

        int magic = buffer.getInt();
        int version = buffer.getInt();
        long loadedTerm = buffer.getLong();
        int loadedVotedFor = buffer.getInt();
        int storedCrc = buffer.getInt();

        if (magic != MAGIC || version != VERSION) {
            throw new IOException("Invalid Raft state file header");
        }

        int actualCrc = crc(file, 0, file.length - Integer.BYTES);

        if (storedCrc != actualCrc) {
            throw new IOException("Raft state checksum mismatch");
        }

        if (loadedTerm < 0) {
            throw new IOException("Invalid persisted Raft term");
        }

        if (loadedVotedFor < -1) {
            throw new IOException("Invalid persisted votedFor");
        }

        currentTerm = loadedTerm;
        votedFor = loadedVotedFor;
    }

    private void save() throws IOException {

        ByteBuffer buffer = ByteBuffer.allocate(24);

        buffer.putInt(MAGIC);
        buffer.putInt(VERSION);
        buffer.putLong(currentTerm);
        buffer.putInt(votedFor);

        int checksum = crc(buffer.array(), 0, 20);
        buffer.putInt(checksum);
        buffer.flip();

        Path temp = path.resolveSibling(path.getFileName() + ".tmp");

        try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }

            channel.force(true);
        }

        try {
            Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static int crc(byte[] data, int offset, int length) {
        CRC32C crc = new CRC32C();
        crc.update(data, offset, length);
        return (int) crc.getValue();
    }

    @Override
    public void close() {}
}

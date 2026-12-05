import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.zip.CRC32C;

public final class RaftProgressStore implements AutoCloseable {

    private static final int MAGIC = 0x52465047; // RFPG
    private static final int VERSION = 1;
    private static final int FILE_SIZE = 28;

    private final Path path;

    private long commitIndex;
    private long lastApplied;

    public RaftProgressStore(Path path) throws IOException {
        this.path = path;

        Path parent = path.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        load();
    }

    private void load() throws IOException {
        if (!Files.exists(path)) {
            commitIndex = 0;
            lastApplied = 0;
            save();
            return;
        }

        byte[] bytes = Files.readAllBytes(path);

        if (bytes.length != FILE_SIZE) {
            throw new IOException("Invalid Raft progress file size");
        }

        ByteBuffer buffer = ByteBuffer.wrap(bytes);

        int magic = buffer.getInt();
        int version = buffer.getInt();

        long loadedCommitIndex = buffer.getLong();
        long loadedLastApplied = buffer.getLong();

        int storedCrc = buffer.getInt();

        CRC32C crc = new CRC32C();
        crc.update(bytes, 0, FILE_SIZE - Integer.BYTES);

        if (magic != MAGIC || version != VERSION) {
            throw new IOException("Invalid Raft progress file header");
        }

        if ((int) crc.getValue() != storedCrc) {
            throw new IOException("Raft progress checksum mismatch");
        }

        if (loadedCommitIndex < 0
                || loadedLastApplied < 0
                || loadedLastApplied > loadedCommitIndex) {
            throw new IOException("Invalid Raft progress indexes");
        }

        commitIndex = loadedCommitIndex;
        lastApplied = loadedLastApplied;
    }

    public synchronized long commitIndex() {
        return commitIndex;
    }

    public synchronized long lastApplied() {
        return lastApplied;
    }

    public synchronized void setCommitIndex(long index)
            throws IOException {

        if (index < commitIndex) {
            throw new IllegalArgumentException(
                    "Commit index cannot decrease"
            );
        }

        if (index == commitIndex) {
            return;
        }

        if (index < lastApplied) {
            throw new IllegalArgumentException(
                    "Commit index cannot be below lastApplied"
            );
        }

        long old = commitIndex;
        commitIndex = index;

        try {
            save();
        } catch (IOException e) {
            commitIndex = old;
            throw e;
        }
    }

    public synchronized void setLastApplied(long index)
            throws IOException {

        if (index < lastApplied) {
            throw new IllegalArgumentException(
                    "Last applied index cannot decrease"
            );
        }

        if (index > commitIndex) {
            throw new IllegalArgumentException(
                    "Cannot apply an uncommitted entry"
            );
        }

        if (index == lastApplied) {
            return;
        }

        long old = lastApplied;
        lastApplied = index;

        try {
            save();
        } catch (IOException e) {
            lastApplied = old;
            throw e;
        }
    }

    private void save() throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(FILE_SIZE);

        buffer.putInt(MAGIC);
        buffer.putInt(VERSION);
        buffer.putLong(commitIndex);
        buffer.putLong(lastApplied);

        CRC32C crc = new CRC32C();
        crc.update(buffer.array(), 0, FILE_SIZE - Integer.BYTES);

        buffer.putInt((int) crc.getValue());
        buffer.flip();

        Path temp = path.resolveSibling(path.getFileName() + ".tmp");

        try (FileChannel channel = FileChannel.open(
                temp,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {

            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }

            channel.force(true);
        }

        try {
            Files.move(
                    temp,
                    path,
                    StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE
            );
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(
                    temp,
                    path,
                    StandardCopyOption.REPLACE_EXISTING
            );
        }
    }

    @Override
    public void close() {
        // No open resources.
    }
}

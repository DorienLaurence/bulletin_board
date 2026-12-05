
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.zip.CRC32C;

/**
 * Persistent Raft log.
 *
 * This log is separate from the application WriteAheadLog.
 * It stores Raft index, term, and command.
 */
public final class RaftLog implements AutoCloseable {

    private static final int MAGIC = 0x52414654; // "RAFT"
    private static final int VERSION = 1;

    private final Path path;
    private FileChannel channel;

    private final List<LogEntry> entries = new ArrayList<>();

    public record LogEntry(long index, long term, RaftCommand command) implements Serializable {
        public LogEntry {
            if (index <= 0) {
                throw new IllegalArgumentException("Invalid log index");
            }
            if (term < 0) {
                throw new IllegalArgumentException("Invalid term");
            }
            Objects.requireNonNull(command, "command");
        }
    }

    public RaftLog(Path path) throws IOException {
        this.path = Objects.requireNonNull(path);
        Path parent = path.toAbsolutePath().getParent();

        if (parent != null) {
            Files.createDirectories(parent);
        }

        channel = FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );

        recover();
    }

    /**
     * Append a new entry at the end of the log.
     * The entry is forced to disk before this method returns.
     */
    public synchronized void append(long term, RaftCommand command)
            throws IOException {

        long index = lastIndex() + 1;

        LogEntry entry = new LogEntry(index, term, command);
        byte[] payload = encode(entry);

        ByteBuffer record = makeRecord(payload);

        channel.position(channel.size());

        while (record.hasRemaining()) {
            channel.write(record);
        }

        channel.force(true);
        entries.add(entry);
    }

    public synchronized long lastIndex() {
        return entries.isEmpty()
                ? 0
                : entries.get(entries.size() - 1).index();
    }

    public synchronized long lastTerm() {
        return entries.isEmpty()
                ? 0
                : entries.get(entries.size() - 1).term();
    }

    /**
     * Raft defines the term of the empty log (index 0) as 0.
     */
    public synchronized long termAt(long index) {
        if (index == 0) {
            return 0;
        }

        if (index < 0 || index > lastIndex()) {
            return -1;
        }

        return entries.get(Math.toIntExact(index - 1)).term();
    }

    public synchronized LogEntry entryAt(long index) {
        if (index <= 0 || index > lastIndex()) {
            return null;
        }

        return entries.get(Math.toIntExact(index - 1));
    }

    /**
     * Returns entries beginning at startIndex, inclusive.
     */
    public synchronized List<LogEntry> entriesFrom(long startIndex) {
        if (startIndex < 1) {
            throw new IllegalArgumentException("startIndex must be >= 1");
        }

        if (startIndex > lastIndex()) {
            return List.of();
        }

        return List.copyOf(
                entries.subList(
                        Math.toIntExact(startIndex - 1),
                        entries.size()
                )
        );
    }

    /**
     * Delete entries starting at fromIndex, inclusive.
     *
     * Used when a follower receives conflicting entries from a leader.
     */
    public synchronized void truncateFrom(long fromIndex)
            throws IOException {

        if (fromIndex < 1) {
            throw new IllegalArgumentException("fromIndex must be >= 1");
        }

        if (fromIndex > lastIndex()) {
            return;
        }

        entries.subList(
                Math.toIntExact(fromIndex - 1),
                entries.size()
        ).clear();

        rewriteFile();
    }

    /**
     * Replace the local suffix beginning at fromIndex with the supplied
     * entries. The supplied entries must have contiguous indexes.
     */
    public synchronized void replaceFrom(
            long fromIndex,
            List<LogEntry> replacement
    ) throws IOException {

        Objects.requireNonNull(replacement, "replacement");

        if (fromIndex < 1) {
            throw new IllegalArgumentException("fromIndex must be >= 1");
        }

        long expected = fromIndex;

        for (LogEntry entry : replacement) {
            if (entry.index() != expected) {
                throw new IllegalArgumentException(
                        "Non-contiguous replacement log"
                );
            }
            expected++;
        }

        if (fromIndex <= lastIndex()) {
            entries.subList(
                    Math.toIntExact(fromIndex - 1),
                    entries.size()
            ).clear();
        }

        entries.addAll(replacement);
        rewriteFile();
    }

    /**
     * Read the complete file into memory.
     * An incomplete final record is treated as a crash during append and
     * truncated. A checksum or format error in a complete record is fatal.
     */
    private void recover() throws IOException {
        entries.clear();

        long fileSize = channel.size();
        long position = 0;
        long expectedIndex = 1;

        while (position < fileSize) {
            long remaining = fileSize - position;

            // Incomplete length header at the end.
            if (remaining < Integer.BYTES) {
                channel.truncate(position);
                break;
            }

            ByteBuffer lengthBuffer = ByteBuffer.allocate(Integer.BYTES);
            readFully(channel, lengthBuffer, position);
            lengthBuffer.flip();

            int length = lengthBuffer.getInt();

            if (length <= 0 || length > 64 * 1024 * 1024) {
                throw new IOException("Invalid Raft log record length at " + position);
            }

            long recordSize = Integer.BYTES + (long) length + Integer.BYTES;

            // Incomplete final record.
            if (remaining < recordSize) {
                channel.truncate(position);
                break;
            }

            ByteBuffer payloadBuffer = ByteBuffer.allocate(length);
            readFully(channel, payloadBuffer, position + Integer.BYTES);
            byte[] payload = payloadBuffer.array();

            ByteBuffer crcBuffer = ByteBuffer.allocate(Integer.BYTES);
            readFully(
                    channel,
                    crcBuffer,
                    position + Integer.BYTES + length
            );
            crcBuffer.flip();

            int storedCrc = crcBuffer.getInt();
            int actualCrc = crc(payload);

            if (storedCrc != actualCrc) {
                throw new IOException("Raft log checksum mismatch at " + position);
            }

            LogEntry entry = decode(payload);

            if (entry.index() != expectedIndex) {
                throw new IOException(
                        "Non-contiguous Raft log: expected index "
                                + expectedIndex + ", got " + entry.index()
                );
            }

            entries.add(entry);
            expectedIndex++;
            position += recordSize;
        }

        channel.position(channel.size());
    }

    private void rewriteFile() throws IOException {
        Path temp = path.resolveSibling(path.getFileName() + ".tmp");

        try (FileChannel output = FileChannel.open(
                temp,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE
        )) {
            for (LogEntry entry : entries) {
                byte[] payload = encode(entry);
                ByteBuffer record = makeRecord(payload);

                while (record.hasRemaining()) {
                    output.write(record);
                }
            }

            output.force(true);
        }

        channel.close();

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

        channel = FileChannel.open(
                path,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );

        channel.position(channel.size());
    }

    private static byte[] encode(LogEntry entry) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();

        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(MAGIC);
            out.writeInt(VERSION);
            out.writeLong(entry.index());
            out.writeLong(entry.term());

            // Serialize the command separately.
            try (ByteArrayOutputStream commandBytes = new ByteArrayOutputStream();
                 ObjectOutputStream commandOut = new ObjectOutputStream(commandBytes)) {

                commandOut.writeObject(entry.command());
                commandOut.flush();

                byte[] command = commandBytes.toByteArray();
                out.writeInt(command.length);
                out.write(command);
            }
        }

        return bytes.toByteArray();
    }

    private static LogEntry decode(byte[] payload) throws IOException {
        try (DataInputStream in = new DataInputStream(
                new ByteArrayInputStream(payload))) {

            int magic = in.readInt();
            int version = in.readInt();

            if (magic != MAGIC || version != VERSION) {
                throw new IOException("Invalid Raft log record header");
            }

            long index = in.readLong();
            long term = in.readLong();

            int commandLength = in.readInt();

            if (commandLength <= 0 || commandLength > in.available()) {
                throw new IOException("Invalid Raft command length");
            }

            byte[] commandBytes = in.readNBytes(commandLength);

            if (in.available() != 0) {
                throw new IOException("Trailing data in Raft log record");
            }

            try (ObjectInputStream commandIn = new ObjectInputStream(
                    new ByteArrayInputStream(commandBytes))) {

                Object object = commandIn.readObject();

                if (!(object instanceof RaftCommand command)) {
                    throw new IOException("Invalid Raft command type");
                }

                return new LogEntry(index, term, command);

            } catch (ClassNotFoundException e) {
                throw new IOException("Could not deserialize Raft command", e);
            }
        }
    }

    private static ByteBuffer makeRecord(byte[] payload) {
        ByteBuffer buffer = ByteBuffer.allocate(
                Integer.BYTES + payload.length + Integer.BYTES
        );

        buffer.putInt(payload.length);
        buffer.put(payload);
        buffer.putInt(crc(payload));
        buffer.flip();

        return buffer;
    }

    private static int crc(byte[] payload) {
        CRC32C crc = new CRC32C();
        crc.update(payload, 0, payload.length);
        return (int) crc.getValue();
    }

    private static void readFully(
            FileChannel channel,
            ByteBuffer buffer,
            long position
    ) throws IOException {

        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, position);

            if (read < 0) {
                throw new EOFException("Unexpected end of Raft log");
            }

            if (read == 0) {
                continue;
            }

            position += read;
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (channel != null && channel.isOpen()) {
            channel.close();
        }
    }
}

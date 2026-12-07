package storage;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.*;
import java.util.zip.CRC32C;

public class SnapshotStore {

    private static final int MAGIC = 0x534E4150;
    private static final int VERSION = 1;

    private static final int MAX_FIELD_SIZE = 64 * 1024 * 1024;
    private static final int MAX_ENTRIES = 10_000_000;

    private final Path snapshotPath;

    public SnapshotStore(Path snapshotPath) {
        this.snapshotPath = snapshotPath;
    }

    public void save(Snapshot snapshot) throws IOException {
        Files.createDirectories(snapshotPath.toAbsolutePath().getParent());

        byte[] payload = encode(snapshot);

        CRC32C crc = new CRC32C();
        crc.update(payload, 0, payload.length);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bytes.write(payload);

        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt((int) crc.getValue());
        out.flush();

        byte[] complete = bytes.toByteArray();

        Path temp = snapshotPath.resolveSibling(snapshotPath.getFileName() + ".tmp");

        try {
            try (FileChannelWrapper file = new FileChannelWrapper(temp)) {
                file.write(complete);
                file.force();
            }

            Files.move(temp, snapshotPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }

        /*try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
            ByteBuffer buffer = ByteBuffer.wrap(payload);

            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }

            channel.force(true);
        }

        Files.move(temp, snapshotPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);*/
    }

    public Snapshot load() throws IOException {
        if (!Files.exists(snapshotPath)) {
            return null;
        }

        byte[] complete = Files.readAllBytes(snapshotPath);

        if (complete.length < 24) {
            throw new IOException("Snapshot file is too small");
        }

        int payloadLength = complete.length - Integer.BYTES;

        byte[] payload = Arrays.copyOf(complete, payloadLength);

        DataInputStream checksumInput = new DataInputStream(new ByteArrayInputStream(complete, payloadLength, Integer.BYTES));

        int storedCrc = checksumInput.readInt();

        CRC32C crc = new CRC32C();
        crc.update(payload, 0, payload.length);

        if ((int) crc.getValue() != storedCrc) {
            throw new IOException("Snapshot checksum error");
        }

        return decode(payload);
    }

    private byte[] encode(Snapshot snapshot) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);

        out.writeInt(MAGIC);
        out.writeInt(VERSION);
        out.writeLong(snapshot.sequence());

        out.writeInt(snapshot.entries().size());

        for (Snapshot.SnapshotEntry entry : snapshot.entries()) {
            out.writeInt(entry.index());
            out.writeLong(entry.messageId().getMostSignificantBits());
            out.writeLong(entry.messageId().getLeastSignificantBits());

            writeBytes(out, entry.value());
            writeBytes(out, entry.tag());
            writeBytes(out, entry.ackHash());

        }

        out.writeInt(snapshot.acceptedAdds().size());

        for (var entry : snapshot.acceptedAdds().entrySet()) {
            byte[] ackHash = Base64.getDecoder().decode(entry.getKey());

            out.writeInt(entry.getValue().index());

            writeBytes(out, ackHash);
            writeBytes(out, entry.getValue().fingerprint());
        }

        out.writeInt(snapshot.acceptedAcks().size());

        for (var entry : snapshot.acceptedAcks().entrySet()) {
            UUID messageId = entry.getKey();
            AckReceipt receipt = entry.getValue();

            out.writeLong(messageId.getMostSignificantBits());
            out.writeLong(messageId.getLeastSignificantBits());

            out.writeInt(receipt.index());
            writeBytes(out, receipt.hash());
        }

        out.flush();

        return bytes.toByteArray();
    }

    private Snapshot decode(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        int magic = in.readInt();
        if (magic != MAGIC) {
            throw new IOException("Invalid snapshot magic number");
        }

        int version = in.readInt();
        if (version != VERSION) {
            throw new IOException("Invalid snapshot version:" + version);
        }

        long sequence = in.readLong();
        if (sequence < 0) {
            throw new IOException("Invalid snapshot sequence");
        }

        int count = in.readInt();
        if (count < 0 || count > MAX_ENTRIES || count > in.available() / 32) {
            throw new IOException("Invalid snapshot entry count");
        }

        List<Snapshot.SnapshotEntry> entries = new ArrayList<>(count);

        for (int i = 0; i < count; i++) {
            int index = in.readInt();
            if (index < 0) {
                throw new IOException("Invalid snapshot index");
            }

            UUID id = new UUID(in.readLong(), in.readLong());

            byte[] value = readBytes(in);
            byte[] tag = readBytes(in);
            byte[] ackHash = readBytes(in);

            entries.add(new Snapshot.SnapshotEntry(index, id, value, tag, ackHash));
        }

        int addCount = in.readInt();
        if (addCount < 0 || addCount > MAX_ENTRIES || addCount > in.available() / 76) {
            throw new IOException("Invalid acceptedAdds count");
        }

        Map<String, AddReceipt> acceptedAdds = new HashMap<>();

        for (int i = 0; i < addCount; i++) {
            int index = in.readInt();
            byte[] ackHash = readBytes(in);
            byte[] fingerprint = readBytes(in);

            if (index < 0 || ackHash.length != 32 || fingerprint.length != 32) {
                throw new IOException("Invalid acceptedAdd entry");
            }

            String key = Base64.getEncoder().encodeToString(ackHash);
            AddReceipt receipt = new AddReceipt(index, fingerprint);

            if (acceptedAdds.putIfAbsent(key, receipt) != null) {
                throw new IOException("Duplicate acceptedAdd entry");
            }
        }

        int ackCount = in.readInt();
        if (ackCount < 0 || ackCount > MAX_ENTRIES || ackCount > in.available() / 56) {
            throw new IOException("Invalid acceptedAcks count");
        }

        Map<UUID, AckReceipt> acceptedAcks = new HashMap<>();

        for (int i = 0; i < ackCount; i++) {
            UUID messageId = new UUID(in.readLong(), in.readLong());
            int index = in.readInt();
            byte[] hash = readBytes(in);

            if (index < 0 || hash.length != 32) {
                throw new IOException("Invalid acceptedAck entry");
            }

            AckReceipt receipt = new AckReceipt(index, hash);

            if (acceptedAcks.putIfAbsent(messageId, receipt) != null) {
                throw new IOException("Duplicate acceptedAck entry");
            }
        }

        if (in.available() != 0) throw new IOException("Unexpected snapshot data");

        return new Snapshot(sequence, entries, acceptedAdds, acceptedAcks);
    }

    private static void writeBytes(DataOutputStream out, byte[] data) throws IOException {
        if (data == null || data.length > MAX_FIELD_SIZE) {
            throw new IOException("Invalid snapshot byte array");
        }

        out.writeInt(data.length);
        out.write(data);
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        int length = in.readInt();

        if (length < 0 || length > MAX_FIELD_SIZE || length > in.available()) {
            throw new IOException("Invalid snapshot byte array length");
        }

        byte[] data = new byte[length];
        in.readFully(data);

        return data;
    }

    private static class FileChannelWrapper implements AutoCloseable {
        private final java.nio.channels.FileChannel channel;

        FileChannelWrapper(Path path) throws IOException {
            channel = java.nio.channels.FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        }

        void write(byte[] data) throws IOException {
            java.nio.ByteBuffer buffer = java.nio.ByteBuffer.wrap(data);

            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
        }

        void force() throws IOException {
            channel.force(true);
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }
    }
}

package storage;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.zip.CRC32C;

public class WriteAheadLog implements AutoCloseable{
    private static final int MAX_RECORD_SIZE = 64 * 1024 * 1024;

    private final Path path;
    private FileChannel channel;

    public WriteAheadLog(Path path) throws IOException {
        this.path = path;

        Files.createDirectories(path.getParent());

        channel = FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );
        channel.position(channel.size());
    }

    public synchronized void append(Operation op) throws IOException {
        byte[] payload = encode(op);

        CRC32C crc = new CRC32C();
        crc.update(payload, 0, payload.length);

        ByteBuffer record = ByteBuffer.allocate(Integer.BYTES + payload.length + Integer.BYTES);

        record.putInt(payload.length);
        record.put(payload);
        record.putInt((int) crc.getValue());
        record.flip();

        channel.position(channel.size());

        while (record.hasRemaining()) {
            channel.write(record);
        }

        channel.force(true);
    }

    public synchronized List<Operation> recover(long snapshotSequence) throws IOException {
        if (snapshotSequence < 0 || snapshotSequence == Long.MAX_VALUE) {
            throw new IOException("Invalid snapshot sequence: " + snapshotSequence);
        }

        List<Operation> operations = new ArrayList<>();

        long position = 0;
        long size = channel.size();
        long lastValidPosition = 0;
        long expectedSequence = - 1;
        boolean firstRecord = true;

        while (position < size) {
            if (size - position < Integer.BYTES) {
                break;
            }

            ByteBuffer lengthBuffer = ByteBuffer.allocate(Integer.BYTES);
            if (!readFully(lengthBuffer, position)) {
                break;
            }

            lengthBuffer.flip();
            int length = lengthBuffer.getInt();
            if (length <= 0 || length > MAX_RECORD_SIZE) {
                throw new IOException("Invalid WAL record length at " + position);
            }

            long recordEnd = position + Integer.BYTES + (long) length + Integer.BYTES;
            if (recordEnd > size) {
                break;
            }

            ByteBuffer payloadBuffer = ByteBuffer.allocate(length);
            if (!readFully(payloadBuffer, position+Integer.BYTES)) {
                break;
            }

            byte[] payload = payloadBuffer.array();
            ByteBuffer crcBuffer = ByteBuffer.allocate(Integer.BYTES);
            if (!readFully(crcBuffer, position + Integer.BYTES + (long) length)) {
                break;
            }

            crcBuffer.flip();
            int storedCrc = crcBuffer.getInt();

            CRC32C crc = new CRC32C();
            crc.update(payload, 0, payload.length);

            if ((int) crc.getValue() != storedCrc) {
//                if (recordEnd == size) {
//                    break;
//                }

                throw new IOException("WAL checksum error at " + position);
            }

            Operation op = decode(payload);

            if (firstRecord) {
                if (op.sequence() == 1) expectedSequence = 1;
                else if (op.sequence() == snapshotSequence + 1) expectedSequence = snapshotSequence + 1;
                else throw new IOException("Unexpected first WAL sequence: " + op.sequence() + ", snapshot sequence: " + snapshotSequence);

                firstRecord = false;
            }


            if (op.sequence() != expectedSequence) {
                throw new IOException("Unexpected WAL sequence: " + op.sequence() + ", expected: " + expectedSequence);
            }

            expectedSequence++;

            if (op.sequence() > snapshotSequence) {
                operations.add(op);
            }

            position = recordEnd;
            lastValidPosition = position;
        }

        if (lastValidPosition < size) {
            channel.truncate(lastValidPosition);
            channel.force(true);
        }

        channel.position(channel.size());

        return operations;
    }

    public synchronized void compact(long snapshotSequence) throws IOException {
        List<Operation> operations = readOperationsForCompaction();

        List<Operation> remaining = operations.stream()
                .filter(op -> op.sequence() > snapshotSequence)
                .toList();

        Path temp = path.resolveSibling(path.getFileName() + ".tmp");

        try {
            try (FileChannel tempChannel = FileChannel.open(temp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                for (Operation op : remaining) {
                    byte[] payload = encode(op);
                    CRC32C crc = new CRC32C();
                    crc.update(payload, 0, payload.length);

                    ByteBuffer record = ByteBuffer.allocate(Integer.BYTES + payload.length + Integer.BYTES);

                    record.putInt(payload.length);
                    record.put(payload);
                    record.putInt((int) crc.getValue());
                    record.flip();

                    while (record.hasRemaining()) {
                        tempChannel.write(record);
                    }
                }

                tempChannel.force(true);
            }

            channel.close();
            channel = null;

            try {
                Files.move(temp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException e) {
                reopenChannel();
                throw e;
            }

            reopenChannel();
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    private boolean readFully(ByteBuffer buffer, long position) throws IOException {
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, position);

            if (read < 0) {
                return false;
            }

            if (read == 0) {
                continue;
            }

            position += read;
        }
        return true;
    }

    private byte[] encode(Operation op) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);

        out.writeByte(1);
        out.writeByte(op.type().ordinal());
        out.writeLong(op.sequence());
        out.writeInt(op.index());

        out.writeLong(op.messageId().getMostSignificantBits());
        out.writeLong(op.messageId().getLeastSignificantBits());

        if (op.type() == OperationType.ADD) {
            writeBytes(out, op.value());
            writeBytes(out, op.tag());
            writeBytes(out, op.ackHash());
        } else {
            writeBytes(out, op.ackHash());
        }

        out.flush();
        return bytes.toByteArray();
    }

    private Operation decode(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));

        int version = in.readUnsignedByte();

        if (version != 1) {
            throw new IOException("Unsupported WAL version: " + version);
        }

        int type = in.readUnsignedByte();

        if (type >= OperationType.values().length) {
            throw new IOException("Invalid operation type: " + type);
        }

        long sequence = in.readLong();
        int index = in.readInt();

        UUID id = new UUID(in.readLong(), in.readLong());

        OperationType operationType = OperationType.values()[type];

        byte[] value = null;
        byte[] tag = null;
        byte[] ackHash;

        if (operationType == OperationType.ADD) {
            value = readBytes(in);
            tag = readBytes(in);
            ackHash = readBytes(in);
        } else {
            ackHash = readBytes(in);
        }

        if (in.available() != 0) {
            throw new IOException("Unexpected WAL data");
        }

        return new Operation(operationType, sequence, index, id, value, tag, ackHash);
    }

    private static void writeBytes(DataOutputStream out, byte[] data) throws IOException {
        if (data == null) {
            throw new IOException("Unexpected null byte array");
        }

        out.writeInt(data.length);
        out.write(data);
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        int length = in.readInt();

        if (length < 0 || length > MAX_RECORD_SIZE || length > in.available()) {
            throw new IOException("Invalid byte array length");
        }

        byte[] data = new byte[length];
        in.readFully(data);

        return data;
    }

    public synchronized long size() throws IOException {
        return channel.size();
    }

    private void reopenChannel() throws IOException {
        channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);

        channel.position(channel.size());
    }

    private List<Operation> readOperationsForCompaction() throws IOException {
        List<Operation> operations = new ArrayList<>();

        long position = 0;
        long size = channel.size();
        long previousSequence = -1;

        while (position < size) {
            if (size - position < Integer.BYTES) {
                throw new IOException("Incomplete WAL record length ");
            }

            ByteBuffer lengthBuffer = ByteBuffer.allocate(4);
            if (!readFully(lengthBuffer, position)) {
                throw new IOException("Could not read WAL record length");
            }

            lengthBuffer.flip();

            int length = lengthBuffer.getInt();
            if (length <= 0 || length > MAX_RECORD_SIZE) {
                throw new IOException("Invalid WAL record length at" + position);
            }

            long recordEnd = position + 4L + length + 4L;
            if (recordEnd > size) {
                throw new IOException("Incomplete WAL record at " + position);
            }

            ByteBuffer payloadBuffer = ByteBuffer.allocate(length);
            if (!readFully(payloadBuffer, position + 4)) {
                throw new IOException("Could not read WAL payload");
            }

            byte[] payload = payloadBuffer.array();

            ByteBuffer crcBuffer = ByteBuffer.allocate(4);
            if (!readFully(crcBuffer, position + 4L + length)) {
                throw new IOException("Could not read WAL checksum");
            }

            crcBuffer.flip();

            int storecCrc = crcBuffer.getInt();
            CRC32C crc = new CRC32C();
            crc.update(payload, 0, payload.length);
            if ((int) crc.getValue() != storecCrc) {
                throw new IOException("WAL checksum error at" + position);
            }

            Operation op = decode(payload);
            if (op.sequence() <= previousSequence) {
                throw new IOException("WAL sequence is not increasing at " + position);
            }

            operations.add(op);
            previousSequence = op.sequence();
            position = recordEnd;
        }

        return operations;
    }

    @Override
    public synchronized void close() throws IOException {
        channel.close();
    }
}

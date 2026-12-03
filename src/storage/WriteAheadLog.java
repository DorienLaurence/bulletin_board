package storage;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.zip.CRC32C;

public class WriteAheadLog implements AutoCloseable{
    private static final int MAX_RECORD_SIZE = 64 * 1024 * 1024;

    private final FileChannel channel;

    public WriteAheadLog(Path path) throws IOException {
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

    public synchronized List<Operation> recover() throws IOException {
        List<Operation> operations = new ArrayList<>();

        long position = 0;
        long size = channel.size();
        long lastValidPosition = 0;
        long expectedSequence = 1;

        while (position < size) {
            if (size - position < Integer.BYTES) {
                break;
            }

            ByteBuffer lengthBuffer = ByteBuffer.allocate(4);

            if (!readFully(lengthBuffer, position)) {
                break;
            }

            lengthBuffer.flip();
            int length = lengthBuffer.getInt();

            if (length <= 0 || length > MAX_RECORD_SIZE) {
                throw new IOException("Invalid WAL record length at " + position);
            }

            long recordEnd = position + 4L + length + 4L;

            if (recordEnd > size) {
                break;
            }

            ByteBuffer payloadBuffer = ByteBuffer.allocate(length);

            if (!readFully(payloadBuffer, position+4)) {
                break;
            }

            byte[] payload = payloadBuffer.array();

            ByteBuffer crcBuffer = ByteBuffer.allocate(4);

            if (!readFully(crcBuffer, position + 4L + length)) {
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
            if (op.sequence() != expectedSequence) {
                throw new IOException("Unexpected WAL sequence: " + op.sequence());
            }

            operations.add(op);

            expectedSequence++;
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

    @Override
    public synchronized void close() throws IOException {
        channel.close();
    }
}




















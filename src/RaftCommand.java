import storage.OperationType;

import java.io.Serializable;
import java.util.UUID;

public record RaftCommand(
        OperationType type,
        int index,
        UUID messageId,
        byte[] value,
        byte[] tag,
        byte[] ackHash
) implements Serializable {

    public RaftCommand {
        if (type == null || messageId == null) {
            throw new IllegalArgumentException("Missing command fields");
        }

        value = value == null ? null : value.clone();
        tag = tag == null ? null : tag.clone();
        ackHash = ackHash == null ? null : ackHash.clone();
    }

    @Override
    public byte[] value() {
        return value == null ? null : value.clone();
    }

    @Override
    public byte[] tag() {
        return tag == null ? null : tag.clone();
    }

    @Override
    public byte[] ackHash() {
        return ackHash == null ? null : ackHash.clone();
    }
}
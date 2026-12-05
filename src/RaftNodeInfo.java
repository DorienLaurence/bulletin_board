import java.io.Serializable;

public record RaftNodeInfo(
        int replicaId,
        int partitionId
) implements Serializable {}
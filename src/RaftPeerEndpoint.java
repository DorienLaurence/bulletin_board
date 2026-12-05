public class RaftPeerEndpoint implements RaftPeer {

    private final int replicaId;
    private final int partitionId;

    public RaftPeerEndpoint(int replicaId, int partitionId) {
        this.replicaId = replicaId;
        this.partitionId = partitionId;
    }

    @Override
    public RaftNodeInfo identify() {
        return new RaftNodeInfo(replicaId, partitionId);
    }
}
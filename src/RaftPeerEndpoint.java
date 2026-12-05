import java.rmi.RemoteException;
import java.rmi.server.UnicastRemoteObject;

public class RaftPeerEndpoint implements RaftPeer {

    private final RaftNode node;
//    private final int replicaId;
//    private final int partitionId;

    public RaftPeerEndpoint(RaftNode node) throws RemoteException {
        this.node = node;
//        this.replicaId = node.replicaId();
//        this.partitionId = node.partitionId();
    }

    @Override
    public RaftNodeInfo identify() {
        return new RaftNodeInfo(node.replicaId(), node.partitionId());
    }

    @Override
    public RequestVoteResult requestVote(RequestVoteArgs args) throws RemoteException {
        return node.requestVote(args);
    }

    @Override
    public AppendEntriesResult appendEntries(AppendEntriesArgs args)
            throws RemoteException {
        return node.appendEntries(args);
    }

    @Override
    public void submitCommand(RaftCommand command)
            throws RemoteException {
        node.proposeCommand(command);
    }

}
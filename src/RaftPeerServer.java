import java.rmi.Remote;
import java.rmi.RemoteException;
import java.rmi.NotBoundException;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.util.HashMap;
import java.util.Map;

public class RaftPeerServer implements AutoCloseable {

    private final Registry registry;

    private final Map<Integer, RaftPeerEndpoint> endpoints = new HashMap<>();

    public RaftPeerServer(
            Registry registry,
            int replicaId,
            int partitions,
            int exportPort,
            Map<Integer, RaftNode> raftNodes
    ) throws RemoteException {

        this.registry = registry;

        try {
            for (int partition = 0; partition < partitions; partition++) {
                RaftNode node = raftNodes.get(partition);

                if (node == null) {
                    throw new IllegalArgumentException("Missing RaftNode for partition " + partition);
                }

                if (node.replicaId() != replicaId || node.partitionId() != partition) {
                    throw new IllegalArgumentException("RaftNode identity does not match partition " + partition);
                }

//                String binding = bindingName(partition);

                RaftPeerEndpoint endpoint = new RaftPeerEndpoint(node);

                // Keep track of the endpoint so it can be unexported
                // if startup fails partway through.
                endpoints.put(partition, endpoint);

                RaftPeer stub = (RaftPeer)
                        UnicastRemoteObject.exportObject(
                                endpoint,
                                exportPort
                        );

                registry.rebind(RaftPeerServer.bindingName(partition), stub);

                Log.info(
                        "Replica %d: registered Raft endpoint for partition %d",
                        replicaId,
                        partition
                );
            }

        } catch (RemoteException | RuntimeException e) {
            try {
                close();
            } catch (RemoteException closeError) {
                e.addSuppressed(closeError);
            }

            throw e;
        }
    }

    public static String bindingName(int partition) {
        return "RaftPeer-partition-" + partition;
    }

    @Override
    public void close() throws RemoteException {
        RemoteException failure = null;

        for (Map.Entry<Integer, RaftPeerEndpoint> entry : endpoints.entrySet()) {

            int partition = entry.getKey();
            RaftPeerEndpoint endpoint = entry.getValue();

            try {
                registry.unbind(bindingName(partition));
            } catch (NotBoundException ignored) {
                // Already unbound.
            } catch (RemoteException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }

            try {
                UnicastRemoteObject.unexportObject(endpoint, true);
            } catch (java.rmi.NoSuchObjectException ignored) {
                // Already unexported.
            }
        }

        endpoints.clear();

        if (failure != null) {
            throw failure;
        }
    }
}
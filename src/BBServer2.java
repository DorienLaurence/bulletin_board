import java.io.IOException;
import java.nio.file.Path;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

public class BBServer2 implements BulletinBoard, AutoCloseable {

    static final String BINDING = "BulletinBoardService";

    private static Registry registry;
    private static BBServer2 instance;

    private final int replicaId;
    private final int partitions;

    private final Map<Integer, PartitionReplica> partitionReplicas;
    private final Map<Integer, RaftNode> raftNodes;

    private final AtomicLong requests = new AtomicLong();

    private BBServer2(int cellCount, int replicaId, int partitions, Path dataDirectory) throws IOException {
        if (partitions <= 0) {
            throw new IllegalArgumentException(
                    "The number of partitions must be positive");
        }

        if (replicaId < 0) {
            throw new IllegalArgumentException(
                    "REPLICA_ID must not be negative");
        }

        if (cellCount <= 0) {
            throw new IllegalArgumentException(
                    "The number of cells must be positive");
        }

        Map<Integer, RaftNode> nodes = new HashMap<>();
        for (int partition = 0; partition < partitions; partition++) {
            Path raftLogPath = dataDirectory.resolve("partition-" + partition + "-raft.log");
            Path raftStatePath = dataDirectory.resolve("partition-" + partition + "-raft.state");
            Path raftProgressPath = dataDirectory.resolve("partition-" + partition + "-raft.progress");

            RaftLog raftLog = new RaftLog(raftLogPath);
            RaftStateStore stateStore = new RaftStateStore(raftStatePath);
            RaftProgressStore progressStore = new RaftProgressStore(raftProgressPath);

            RaftNode node = new RaftNode(
                    replicaId,
                    partition,
                    3,
                    raftLog,
                    stateStore,
                    progressStore,
                    Map.of()
            );

            nodes.put(partition, node);
        }

        this.raftNodes = Map.copyOf(nodes);

        this.replicaId = replicaId;
        this.partitions = partitions;

        Map<Integer, PartitionReplica> replicas = new HashMap<>();

        try {
            // Every physical server hosts every logical partition.
            for (int partition = 0; partition < partitions; partition++) {
                PartitionReplica partitionReplica =
                        new PartitionReplica(
                                partition,
                                partitions,
                                cellCount,
                                dataDirectory
                        );

                replicas.put(partition, partitionReplica);
            }

        } catch (IOException | RuntimeException e) {
            // Close already-open WAL files if startup fails.
            for (PartitionReplica replica : replicas.values()) {
                try {
                    replica.close();
                } catch (IOException closeError) {
                    e.addSuppressed(closeError);
                }
            }

            throw e;
        }

        this.partitionReplicas = Map.copyOf(replicas);

        for (int partition = 0; partition < partitions; partition++) {
            PartitionReplica application = partitionReplicas.get(partition);
            RaftNode raftNode = raftNodes.get(partition);

            try {
                raftNode.setCommandApplier((raftIndex, command) -> application.applyCommitted(raftIndex, command));
                raftNode.setCommandValidator(command -> {

                    if (command.type() != storage.OperationType.ACK) {
                        return true;
                    }

                    return application.canAckHash(
                            command.index(),
                            command.messageId(),
                            command.ackHash()
                    );
                });
            } catch (RemoteException e) {
                throw new IOException("Failed to recover committed commands for partition " + partition, e);
            }
        }
    }

    /**
     * Find the local partition replica responsible for a global index.
     */
    private PartitionReplica replicaFor(int index) {
        if (index < 0) {
            throw new IllegalArgumentException(
                    "Cell index must not be negative");
        }

        int partition = Math.floorMod(index, partitions);

        PartitionReplica replica = partitionReplicas.get(partition);

        if (replica == null) {
            throw new IllegalStateException(
                    "No local replica for partition " + partition);
        }

        return replica;
    }


    @Override
    public void add(
            int index,
            byte[] value,
            byte[] tag,
            byte[] ackHash
    ) throws RemoteException, WrongPartitionException {

        requests.incrementAndGet();

        if (value == null || tag == null || ackHash == null) {
            throw new IllegalArgumentException(
                    "Message value, tag and ACK hash must not be null"
            );
        }

        if (tag.length != 32 || ackHash.length != 32) {
            throw new IllegalArgumentException(
                    "Tag and ACK hash must be exactly 32 bytes"
            );
        }

        int partition = Math.floorMod(index, partitions);

        // Also validates that the index is nonnegative.
        replicaFor(index);

        RaftNode node = raftNodes.get(partition);

        RaftCommand command = new RaftCommand(
                storage.OperationType.ADD,
                index,
                java.util.UUID.randomUUID(),
                value,
                tag,
                ackHash
        );

        node.forwardCommand(command);
    }


    @Override
    public PeekedMessage get(
            int index,
            byte[] token
    ) throws WrongPartitionException {

        requests.incrementAndGet();

        return replicaFor(index).get(index, token);
    }


    @Override
    public boolean ack(
            int index,
            java.util.UUID messageId,
            byte[] ackSecret
    ) throws RemoteException, WrongPartitionException {

        requests.incrementAndGet();

        int partition = Math.floorMod(index, partitions);
        RaftNode node = raftNodes.get(partition);

        if (messageId == null) {
            throw new IllegalArgumentException(
                    "Message ID must not be null"
            );
        }

        if (ackSecret == null || ackSecret.length != 32) {
            throw new IllegalArgumentException(
                    "ACK secret must be exactly 32 bytes"
            );
        }

        byte[] ackHash = Tags.fromToken(ackSecret);

        RaftCommand command = new RaftCommand(
                storage.OperationType.ACK,
                index,
                messageId,
                null,
                null,
                ackHash
        );

        return node.forwardCommand(command);
    }


    /**
     * Compatibility method for the existing BulletinBoard interface.
     *
     * A BBServer no longer represents one partition. It represents
     * one physical replica process. Therefore this returns replicaId.
     *
     * Prefer renaming partition() to replicaId() in BulletinBoard
     * and in the client code in a later interface cleanup.
     */
    @Override
    public int partition() {
        return replicaId;
    }

    public int replicaId() {
        return replicaId;
    }

    public int partitionCount() {
        return partitions;
    }

    public int getCellCount() {
        // All partitions are currently configured with the same count.
        return partitionReplicas.get(0).getCellCount();
    }

    private void discoverRaftPeers(int registryPort) throws Exception {

        String[] hosts = {"p0", "p1", "p2"};

        for (int partition = 0; partition < partitions; partition++) {
            Map<Integer, RaftPeer> peers = new HashMap<>();

            for (int replica = 0; replica < hosts.length; replica++) {
                RaftPeer peer = null;

                // Retry because other Docker containers may still be starting.
                for (int attempt = 0; attempt < 30; attempt++) {
                    try {
                        peer = RaftPeerDirectory.lookup(
                                hosts[replica],
                                registryPort,
                                partition
                        );

                        RaftNodeInfo info = peer.identify();

                        if (info.replicaId() != replica
                                || info.partitionId() != partition) {
                            throw new IllegalStateException(
                                    "Unexpected Raft peer identity"
                            );
                        }

                        break;

                    } catch (Exception e) {
                        if (attempt == 29) {
                            throw new IllegalStateException(
                                    "Could not discover replica " + replica
                                            + " for partition " + partition,
                                    e
                            );
                        }

                        Thread.sleep(1000);
                    }
                }

                peers.put(replica, peer);
            }

            raftNodes.get(partition).setPeers(peers);

            Log.info(
                    "Replica %d: discovered %d peers for partition %d",
                    replicaId,
                    peers.size(),
                    partition
            );
        }
    }

    @Override
    public synchronized String toString() {
        StringBuilder builder = new StringBuilder();

        builder.append("BBServer replica ")
                .append(replicaId)
                .append("\n");

        for (int partition = 0;
             partition < partitions;
             partition++) {

            builder.append(partitionReplicas.get(partition));
            builder.append("\n");
        }

        return builder.toString();
    }

    /**
     * Start the RMI server.
     */
    static void run() throws Exception {
        // One process ID per physical server.
        int replicaId = Config.envInt("REPLICA_ID", 0);
        int partitions = Config.envInt("PARTITIONS", 3);
        int registryPort = Config.envInt("REGISTRY_PORT", 1099);
        int stubPort = Config.envInt("EXPORT_PORT", 0);
        int cellCount = Config.envInt("CELLCOUNT", 20);

        Path dataDirectory = Path.of(Config.env("DATA_DIR", "/app/data"));

        instance = new BBServer2(
                cellCount,
                replicaId,
                partitions,
                dataDirectory
        );

        registry = LocateRegistry.createRegistry(registryPort);
        BulletinBoard stub = (BulletinBoard) UnicastRemoteObject.exportObject(instance, stubPort);
        registry.rebind(BINDING, stub);


        RaftPeerServer raftPeerServer = new RaftPeerServer(registry, replicaId, partitions, stubPort, instance.raftNodes);

        Log.info(
                "Replica %d ready, hosting %d partitions, registry port %d",
                replicaId,
                partitions,
                registryPort
        );

        instance.discoverRaftPeers(registryPort);

        for (RaftNode node : instance.raftNodes.values()) {
            node.start();
        }

        for (int partition = 0; partition < partitions; partition++) {
            RaftNode node = instance.raftNodes.get(partition);

            Log.info(
                    "Replica %d, partition %d: term=%d, commitIndex=%d, lastApplied=%d",
                    replicaId,
                    partition,
                    node.currentTerm(),
                    node.commitIndex(),
                    node.lastApplied()
            );
        }

        Log.info("Replica %d: Raft peer discovery completed", replicaId);

        Log.info("Stub handed to clients: %s", stub);

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    try {
                        raftPeerServer.close();
                        instance.close();
                    } catch (Exception e) {
                        Log.info("Error closing server: %s", e.getMessage());
                    }
                })
        );

        while (true) {
            Thread.sleep(10_000);

            Log.info(
                    "Replica %d: %d requests served",
                    replicaId,
                    instance.requests.get()
            );

            for (int partition = 0; partition < partitions; partition++) {
                PartitionReplica replica = instance.partitionReplicas.get(partition);

                Log.info(
                        "Replica %d, partition %d: sequence %d",
                        replicaId,
                        partition,
                        replica.getSequence()
                );
            }
        }
    }

    @Override
    public void close() throws IOException {
        IOException failure = null;

        for (PartitionReplica replica : partitionReplicas.values()) {
            try {
                replica.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }

        for (RaftNode node : raftNodes.values()) {
            try {
                node.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }

        if (failure != null) {
            throw failure;
        }
    }
}

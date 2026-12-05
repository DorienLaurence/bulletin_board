import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;

public class RaftPeerDirectory {

    public static RaftPeer lookup(
            String host,
            int registryPort,
            int partition
    ) throws Exception {

        Registry registry =
                LocateRegistry.getRegistry(host, registryPort);

        return (RaftPeer) registry.lookup(
                RaftPeerServer.bindingName(partition)
        );
    }
}
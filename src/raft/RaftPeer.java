package raft;

import java.rmi.Remote;
import java.rmi.RemoteException;

public interface RaftPeer extends Remote {

    RaftNodeInfo identify() throws RemoteException;

    RequestVoteResult requestVote(RequestVoteArgs args) throws RemoteException;

    AppendEntriesResult appendEntries(AppendEntriesArgs args) throws RemoteException;

    boolean submitCommand(RaftCommand command) throws RemoteException;

}
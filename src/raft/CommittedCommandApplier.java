package raft;

@FunctionalInterface
public interface CommittedCommandApplier {
    void apply(long raftIndex, RaftCommand command) throws Exception;
}

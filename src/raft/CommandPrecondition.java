package raft;

@FunctionalInterface
public interface CommandPrecondition {
    boolean test() throws Exception;
}

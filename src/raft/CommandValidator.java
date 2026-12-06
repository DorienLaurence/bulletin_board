package raft;

@FunctionalInterface
public interface CommandValidator {
    boolean validate(RaftCommand command) throws Exception;
}
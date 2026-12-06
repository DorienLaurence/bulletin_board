package raft;

import java.io.Serializable;

public record AppendEntriesResult(long term, boolean success) implements Serializable {}

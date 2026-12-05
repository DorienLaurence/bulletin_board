import java.io.Serializable;
import java.util.List;

public record AppendEntriesArgs(
        long term,
        int leaderId,
        long prevLogIndex,
        long prevLogTerm,
        List<RaftLog.LogEntry> entries,
        long leaderCommit
) implements Serializable {

    public AppendEntriesArgs {
        if (term < 0 || leaderId < 0 ||
                prevLogIndex < 0 || prevLogTerm < 0 ||
                leaderCommit < 0) {
            throw new IllegalArgumentException("Invalid AppendEntries arguments");
        }

        entries = List.copyOf(entries);
    }
}

import java.io.Serializable;

public record RequestVoteArgs(
        long term,
        int candidateId,
        long lastLogIndex,
        long lastLogTerm
) implements Serializable {

    public RequestVoteArgs {
        if (term < 0) {
            throw new IllegalArgumentException("Invalid term");
        }

        if (candidateId < 0) {
            throw new IllegalArgumentException("Invalid candidate ID");
        }

        if (lastLogIndex < 0 || lastLogTerm < 0) {
            throw new IllegalArgumentException("Invalid log information");
        }
    }
}

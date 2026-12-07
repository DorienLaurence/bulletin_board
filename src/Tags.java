import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;

public final class Tags {
    public static final int LENGTH_BYTES = 32;

    private Tags() { }

    public static byte[] fromToken(byte[] token) {
        Objects.requireNonNull(token, "token must not be null");
        if (token.length == 0) {
            throw new IllegalArgumentException("The token must not be empty");
        }
        try {
            // Een nieuw digest per oproep: geen gedeeld, muteerbaar hashobject.
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] tag = md.digest(token);
            return tag;
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable in this Java runtime", exception);
        }
    }
}

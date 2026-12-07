import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** De inhoud van een bericht vóór encryptie. */
record MessagePacket(String message, int nextIndex, byte[] nextToken, byte[] ackSecret, byte[] salt) {
    static final int SALT_BYTES = 32;

    //allocatie in ByteBuffer
    private static final int METADATA_BYTES = Integer.BYTES + ChannelState.TOKEN_BYTES
            + BulletinBoard.ackSecretLength + SALT_BYTES;


    byte[] encode() {
        byte[] messageBytes = message.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(messageBytes.length + METADATA_BYTES)
                .put(messageBytes)
                .putInt(nextIndex)
                .put(nextToken)
                .put(ackSecret)
                .put(salt)
                .array();
    }

    static MessagePacket decode(byte[] plaintext) {
        int messageLength = plaintext.length - METADATA_BYTES;
        if (messageLength < 0) {
            throw new IllegalStateException("Decrypted data is too short");
        }

        ByteBuffer buffer = ByteBuffer.wrap(plaintext);
        byte[] messageBytes = new byte[messageLength];
        byte[] nextToken = new byte[ChannelState.TOKEN_BYTES];
        byte[] ackSecret = new byte[BulletinBoard.ackSecretLength];
        byte[] salt = new byte[SALT_BYTES];

        buffer.get(messageBytes);
        int nextIndex = buffer.getInt();
        buffer.get(nextToken);
        buffer.get(ackSecret);
        buffer.get(salt);

        return new MessagePacket(new String(messageBytes, StandardCharsets.UTF_8),
                nextIndex, nextToken, ackSecret, salt);
    }
}


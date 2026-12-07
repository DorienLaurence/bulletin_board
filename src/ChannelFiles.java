import javax.crypto.spec.SecretKeySpec;
import java.io.BufferedReader;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.NoSuchAlgorithmException;
import java.util.*;

final class ChannelFiles {
    private ChannelFiles() {}

    static void createPair(Path directory, String first, String second, int totalCells)
            throws IOException, NoSuchAlgorithmException {
        validateName(first);
        validateName(second);
        if (first.equalsIgnoreCase(second)) {
            throw new IllegalArgumentException("Use two different names");
        }
        ChannelState forward = new ChannelState(totalCells);
        ChannelState reverse = new ChannelState(totalCells);

        Path output = directory.toAbsolutePath().normalize();

        /*Files.createDirectories(output.getParent());
        Files.createDirectory(output);*/
        Files.createDirectories(output);

        Path firstDir = output.resolve(first);
        Path secondDir = output.resolve(second);

        Files.createDirectories(firstDir);
        Files.createDirectories(secondDir);

        Path firstFile = firstDir.resolve(second + ".properties");
        Path secondFile = secondDir.resolve(first + ".properties");

        if (Files.exists(firstFile) || Files.exists(secondFile)) {
            throw new IllegalStateException("A channel already exists between " + first + " and " + second);
        }

        boolean firstCreated = false;
        boolean secondCreated = false;

        try {
            Files.createFile(firstFile);
            firstCreated = true;

            Files.createFile(secondFile);
            secondCreated = true;

            write(firstFile, forward, reverse);
            write(secondFile, reverse, forward);
        } catch (IOException | RuntimeException failure) {
            try {
                if (firstCreated) {
                    Files.deleteIfExists(firstFile);
                }
                if (secondCreated) {
                    Files.deleteIfExists(secondFile);
                }
            } catch (IOException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    static void createAllPairs(Path directory, List<String> users, int totalCells) throws IOException, NoSuchAlgorithmException {
        for (int i=0; i<users.size(); i++) {
            for (int j = i+1; j < users.size(); j++) {
                String first = users.get(i);
                String second = users.get(j);

                createPair(directory, first, second, totalCells);
            }
        }
    }

    static void createManualContacts(Path directory, String manualClient, List<String> contacts, int totalCells) throws IOException, NoSuchAlgorithmException {
        validateName(manualClient);

        if (contacts.isEmpty()) throw new IllegalArgumentException("Specify at least one contact");

        Set<String> uniqueNames = new HashSet<>();

        for (String contact : contacts) {
            validateName(contact);

            if (manualClient.equalsIgnoreCase(contact)) throw new IllegalArgumentException("A client cannot be its own contact.");

            if (!uniqueNames.add(contact.toLowerCase())) throw new IllegalArgumentException("Duplicate contact " + contact);

            createPair(directory, manualClient, contact, totalCells);
        }
    }

    static void validateName(String name) {
        if (!name.matches("[A-Za-z0-9][A-Za-z0-9_-]*")) {
            throw new IllegalArgumentException("Contact names must start with an ASCII letter or digit and may also contain hyphens and underscores");
        }
    }

    static BBClient.ClientChannels load(Path file) throws IOException {
        Properties properties = new Properties();
        try (BufferedReader reader = Files.newBufferedReader(file)) {
            properties.load(reader);
        }

        Base64.Decoder decoder = Base64.getDecoder();
        byte[] pendingSend = properties.containsKey("pending.send") ? decoder.decode(required(properties, "pending.send")) : null;

        BulletinBoard.PeekedMessage pendingReceive = null;
        if (properties.containsKey("pending.receive.id")) {
            pendingReceive = new BulletinBoard.PeekedMessage(
                    UUID.fromString(required(properties, "pending.receive.id")),
                    decoder.decode(required(properties, "pending.receive.message")));
        }

        //return de sendState en receiveState en indien mogelijk pendingSend en pendingReceive
        return new BBClient.ClientChannels(read(properties, "send"), read(properties, "receive"),pendingSend, pendingReceive);
    }


    static void saveState(Path file, BBClient.ClientChannels state) throws IOException {
        Properties p = new Properties();
        put(p, "send", state.send());
        put(p, "receive", state.receive());

        Base64.Encoder encoder = Base64.getEncoder();
        if (state.pendingSend() != null) {
            p.setProperty("pending.send", encoder.encodeToString(state.pendingSend()));
        }

        var pending = state.pendingReceive();
        if (pending != null) {
            p.setProperty("pending.receive.id", pending.id().toString());
            p.setProperty("pending.receive.message", encoder.encodeToString(pending.message()));
        }

        Path directory = file.toAbsolutePath().getParent();
        Files.createDirectories(directory);
        Path temporary = Files.createTempFile(directory, "channel-", ".tmp");
        try {
            try (var channel = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                p.store(Channels.newOutputStream(channel), "Actuele kanaaltoestand");
                channel.force(true);
            }
            Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static ChannelState read(Properties properties, String direction) {
        String key = required(properties, direction + ".key");
        String token = required(properties, direction + ".token");
        String index = required(properties, direction + ".index");
        try {
            byte[] keyBytes = Base64.getDecoder().decode(key);
            if (keyBytes.length != 32) {
                throw new IllegalArgumentException("Expected an AES-256 key");
            }
            return new ChannelState(new SecretKeySpec(keyBytes, "AES"), Integer.parseInt(index),
                    Base64.getDecoder().decode(token));
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("Invalid channel data for " + direction);
        }
    }

    private static String required(Properties properties, String key) {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing field: " + key);
        }
        return value.strip();
    }

    private static void write(Path file, ChannelState send, ChannelState receive) throws IOException {
        Properties properties = new Properties();
        put(properties, "send", send);
        put(properties, "receive", receive);
        try (var writer = Files.newBufferedWriter(file)) {
            properties.store(writer, "Begintoestand van een gesprek");
        }
    }

    private static void put(Properties properties, String prefix, ChannelState state) {
        Base64.Encoder encoder = Base64.getEncoder();
        properties.setProperty(prefix + ".key", encoder.encodeToString(state.key().getEncoded()));
        properties.setProperty(prefix + ".index", Integer.toString(state.index()));
        properties.setProperty(prefix + ".token", encoder.encodeToString(state.token()));
    }
}

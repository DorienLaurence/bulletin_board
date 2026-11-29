import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.List;
import java.util.Properties;

final class ChannelFiles {
    private ChannelFiles() {}

    static void createPair(Path directory, String first, String second, int totalCells)
            throws IOException, NoSuchAlgorithmException {
        validateName(first);
        validateName(second);
        if (first.equalsIgnoreCase(second)) {
            throw new IllegalArgumentException("Gebruik twee verschillende namen.");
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
            throw new IllegalStateException("Kanaal bestaat al tssen " + first + " en " + second);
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

    static void validateName(String name) {
        if (!name.matches("[A-Za-z0-9][A-Za-z0-9_-]*")) {
            throw new IllegalArgumentException("Gebruik letters, cijfers, - of _ voor een contactnaam.");
        }
    }

    static BBClient.ClientChannels load(Path file) throws IOException {
        Properties properties = new Properties();
        try (var reader = Files.newBufferedReader(file)) {
            properties.load(reader);
        }
        return new BBClient.ClientChannels(read(properties, "send"), read(properties, "receive"));
    }

    private static ChannelState read(Properties properties, String direction) {
        String key = required(properties, direction + ".key");
        String token = required(properties, direction + ".token");
        String index = required(properties, direction + ".index");
        try {
            byte[] keyBytes = Base64.getDecoder().decode(key);
            if (keyBytes.length != 32) {
                throw new IllegalArgumentException("Verwacht een AES-256-sleutel.");
            }
            return new ChannelState(new SecretKeySpec(keyBytes, "AES"), Integer.parseInt(index),
                    Base64.getDecoder().decode(token));
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("Ongeldige kanaalgegevens voor " + direction);
        }
    }

    private static String required(Properties properties, String key) {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Ontbrekend veld " + key);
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

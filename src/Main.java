import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;

public class Main {
    public static void main(String[] args) throws Exception {
        String role = Config.env("ROLE", "server");
        switch (role) {
            case "server" -> BBServer2.run();
            case "client" -> BBClient.run();
            case "setup" -> {
                if (args.length < 4) {
                    throw new IllegalArgumentException("Gebruik: Main setup <nieuwe map> <naam 1> <naam 2> <totaal cellen>");
                }

                Path directory = Path.of(args[0]);
                int totalCells = Integer.parseInt(args[1]);

                var users = java.util.Arrays.asList(java.util.Arrays.copyOfRange(args, 2, args.length));

                if (users.size() < 2) {
                    throw new IllegalArgumentException("Geef minstens twee gebruikers op.");
                }

                Set<String> uniqueNames = new HashSet<>();

                for (String user : users) {
                    ChannelFiles.validateName(user);
                    if (!uniqueNames.add(user.toLowerCase())) {
                        throw new IllegalArgumentException("Dubbele gebruikersnaam: " + user);
                    }
                }

                ChannelFiles.createAllPairs(directory, users, totalCells);

                System.out.println("Setup completed for " + users.size() + " clients.");

                //ChannelFiles.createPair(Path.of(args[1]), args[2], args[3], Integer.parseInt(args[4]));

            }
            default -> {
                System.out.println("Unknown role: '" + role + "' (expected server or client)");
                System.exit(2);
            }

        }

    }
}

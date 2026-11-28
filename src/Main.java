import java.nio.file.Path;

public class Main {
    public static void main(String[] args) throws Exception {
        String role = Config.env("ROLE", "server");
        switch (role) {
            case "server" -> BBServer.run();
            case "client" -> BBClient.run();
            case "setup" -> {
                if (args.length != 5) {
                    throw new IllegalArgumentException("Gebruik: Main setup <nieuwe map> <naam 1> <naam 2> <totaal cellen>");
                }
                ChannelFiles.createPair(Path.of(args[1]), args[2], args[3], Integer.parseInt(args[4]));

            }
            default -> {
                System.out.println("Unknown role: '" + role + "' (expected server or client)");
                System.exit(2);
            }

        }

    }
}

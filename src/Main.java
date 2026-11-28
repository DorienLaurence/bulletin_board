import java.nio.file.Path;

public class Main {
    public static void main(String[] args) throws Exception {
        String role = args[0];
        switch (role) {
            case "server" -> BBServer.run();
            case "client" ->{
                String name = Config.require("CLIENT_NAME");
                Path contacts = Path.of(Config.require("CONTACTS_DIR"));
                BBClient.installConnectTimeout(Config.envInt("CONNECT_TIMEOUT_MS", 5000));
                BBClient client = new BBClient(name, Config.env("SERVERS", "localhost:1099"));

                client.run(contacts);

            }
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

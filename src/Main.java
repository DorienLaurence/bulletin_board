public class Main {
    public static void main(String[] args) throws Exception {
        String role = args[0];
        switch (role) {
            case "server" -> BBServer.run();
            case "client" -> BBClient.run();
            default -> {
                System.out.println("Unknown role: '" + role + "' (expected server or client)");
                System.exit(2);
            }

        }

    }
}

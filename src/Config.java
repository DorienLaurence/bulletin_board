
/** All configuration comes from environment variables, with defaults for running on localhost. */
final class Config {
    static final int PARTITIONS = 3;
    static final int CELLS_PER_PARTITION = 20;
    static final int TOTAL_CELLS = PARTITIONS * CELLS_PER_PARTITION;
    static final int DEFAULT_REGISTRY_PORT = 1099;
    static final int DEFAULT_EXPORT_PORT = 1100;

    private Config() {}

    static String env(String key, String def) {
        String v = System.getenv(key);
        return (v == null || v.isBlank()) ? def : v.trim();
    }

    static int envInt(String key, int def) {
        return Integer.parseInt(env(key, Integer.toString(def)));
    }

    static String require(String key) {
        String v = System.getenv(key);
        if (v == null || v.isBlank()) {
            System.err.println("missing required environment variable " + key);
            System.exit(2);
        }
        return v.trim();
    }

    public static long envLong(String key, long def) {
        return Long.parseLong(env(key, Long.toString(def)));
    }
}

import java.util.HashMap;
import java.util.Map;

public class Main {
    public static void main(String[] args) throws Exception {
        Map<String, String> opts = parseArgs(args);
        String mode = opts.getOrDefault("mode", "server");
        int drop = Integer.parseInt(opts.getOrDefault("drop", "0"));
        int dup = Integer.parseInt(opts.getOrDefault("dup", "0"));

        if ("server".equalsIgnoreCase(mode)) {
            int port = Integer.parseInt(opts.getOrDefault("port", "4445"));
            new MudServer(drop, dup).start(port);
        } else if ("client".equalsIgnoreCase(mode)) {
            String host = opts.getOrDefault("host", "localhost");
            int port = Integer.parseInt(opts.getOrDefault("port", "4445"));
            String nick = opts.getOrDefault("nick", "Gracz" + (System.currentTimeMillis() % 1000));
            new MudClient(host, port, nick, drop, dup).start();
        } else {
            System.out.println("Użycie: --mode=server|client [--host=localhost] [--port=4445] [--nick=Ala] [--drop=30] [--dup=20]");
        }
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> map = new HashMap<>();
        for (String arg : args) {
            if (arg.startsWith("--") && arg.contains("=")) {
                int eq = arg.indexOf('=');
                map.put(arg.substring(2, eq), arg.substring(eq + 1));
            }
        }
        return map;
    }
}
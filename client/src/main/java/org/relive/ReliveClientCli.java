package org.relive;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;

import static java.nio.charset.StandardCharsets.UTF_8;

/** Runs one embedded index operation in the caller's process. */
public final class ReliveClientCli {
    private ReliveClientCli() {}

    public static void main(String[] args) throws IOException {
        if (!(args.length == 2 && args[1].equals("init")
                || args.length == 3 && (args[1].equals("read") || args[1].equals("write") || args[1].equals("bind"))))
            throw new IllegalArgumentException("Usage: ReliveClientCli CONFIG init | bind VALUE | read SHARD | write SHARD");
        var config = ReliveClientConfig.load(Path.of(args[0]));
        if (args[1].equals("init")) {
            print(ReliveClient.initialize(config));
            return;
        }
        if (args[1].equals("bind")) {
            try (var client = ReliveClient.open(config)) { client.bind(args[2]); }
            print(Map.of("bound", true));
            return;
        }
        byte[] payload = System.in.readNBytes(Protocol.MAX_BYTES + 1);
        if (payload.length > Protocol.MAX_BYTES) throw new IllegalArgumentException("Request exceeds 8 MiB");
        String json = new String(payload, UTF_8);
        try (var client = ReliveClient.open(config)) {
            if (args[1].equals("write")) {
                print(client.write(args[2], Protocol.decode(json, Protocol.Write.class)));
            } else {
                client.stream(args[2], Protocol.decode(json, Protocol.Read.class), new ReliveClient.ReadSink() {
                    @Override public void begin(long ts, int scans) { print(Map.of("ts", ts, "scans", scans)); }
                    @Override public void entry(int scan, Protocol.Entry entry) { print(Map.of("scan", scan, "entry", entry)); }
                });
                print(Map.of("done", true));
            }
        }
        if (System.out.checkError()) throw new IOException("Cannot write operation result");
    }

    private static void print(Object value) { System.out.println(Protocol.JSON.toJson(value)); }
}

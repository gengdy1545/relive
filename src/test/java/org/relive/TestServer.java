package org.relive;

import java.nio.file.Path;

/** Process boundary fixture; never packaged in the runnable server. */
public final class TestServer {
    public static void main(String[] args) throws Exception {
        var store = TestStores.open(Path.of(args[0]), 4L << 20, args[1]);
        var server = new IndexServer(store, 0);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try { server.close(); }
            catch (Exception error) { error.printStackTrace(); }
        }));
        System.out.println("LISTENING " + server.address());
    }
}

package org.relive.compactor;

import com.google.gson.Gson;
import org.relive.Maintenance;
import org.relive.ReliveClientConfig;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Runs one maintenance round and exits, so a scheduler on short-lived compute can start it. Clients never run it.
 * Prints one JSON report per shard; any shard failure makes the process exit with status 1. {@code --plan-collection}
 * adds what a collector could delete and why; nothing is deleted.
 */
public final class Compactor {
    private Compactor() {}

    public static void main(String[] args) throws IOException {
        var shards = new ArrayList<String>();
        Path temporary = null;
        String config = null;
        boolean flush = true, lower = true, checkpoint = true, plan = false;
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--shard" -> shards.add(argument(args, ++i));
                case "--temporary" -> temporary = Path.of(argument(args, ++i));
                case "--no-flush" -> flush = false;
                case "--no-lower" -> lower = false;
                case "--no-checkpoint" -> checkpoint = false;
                case "--plan-collection" -> plan = true;
                default -> {
                    if (config != null || args[i].startsWith("--")) usage();
                    config = args[i];
                }
            }
        }
        if (config == null) usage();
        if (temporary == null) temporary = Path.of(System.getProperty("java.io.tmpdir"));
        Files.createDirectories(temporary);
        var reports = Maintenance.runOnce(ReliveClientConfig.load(Path.of(config)),
                new Maintenance.Options(shards, temporary, flush, lower, checkpoint, plan));
        var json = new Gson();
        boolean failed = false;
        for (var report : reports) {
            System.out.println(json.toJson(report));
            failed |= report.failure() != null;
        }
        if (System.out.checkError()) throw new IOException("Cannot write the maintenance report");
        if (failed) System.exit(1);
    }

    private static String argument(String[] args, int index) {
        if (index >= args.length) usage();
        return args[index];
    }

    private static void usage() {
        throw new IllegalArgumentException(
                "Usage: java -jar relive-compactor.jar CONFIG [--shard ID]... [--temporary DIR] [--no-flush] [--no-lower] [--no-checkpoint] [--plan-collection]");
    }
}

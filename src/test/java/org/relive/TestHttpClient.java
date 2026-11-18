package org.relive;

import com.google.gson.JsonElement;
import org.relive.Protocol.Ack;
import org.relive.Protocol.Entry;
import org.relive.Protocol.Read;
import org.relive.Protocol.Write;
import org.relive.TestStores.Results;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Loopback client for the small, independently checked probe and test results. */
final class TestHttpClient {
    private final URI address;
    private final HttpClient http;
    private final Duration timeout;

    TestHttpClient(URI address) {
        this(address, HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build(), Duration.ofSeconds(15));
    }

    TestHttpClient(URI address, HttpClient http, Duration timeout) {
        this.address = address;
        this.http = http;
        this.timeout = timeout;
    }

    Ack write(Write write) throws IOException, InterruptedException {
        return Protocol.decode(post("/write", write), Ack.class);
    }

    Results read(Read read) throws IOException, InterruptedException {
        return collect(read, post("/stream", read));
    }

    private record Header(long ts, int scans) {}
    private record Row(int scan, Entry entry) {}
    private record End(boolean done, List<JsonElement> counts) {}

    static Results collect(Read read, String body) throws IOException {
        if (!body.endsWith("\n")) throw new IOException("Unterminated Relive stream frame");
        var lines = body.lines().iterator();
        var scans = new ArrayList<List<Entry>>();
        try {
            var header = Protocol.decode(lines.next(), Header.class);
            if (header.ts() != read.ts() || header.scans() != read.scans().size())
                throw new IOException("Relive stream header differs from request");
            for (int i = 0; i < header.scans(); i++) scans.add(new ArrayList<>());
            int previous = 0;
            while (lines.hasNext()) {
                String line = lines.next();
                if (!lines.hasNext()) {
                    var end = Protocol.decode(line, End.class);
                    if (!end.done() || end.counts().size() != scans.size())
                        throw new IOException("Invalid Relive terminal counts");
                    for (int i = 0; i < scans.size(); i++)
                        if (!Integer.toString(scans.get(i).size()).equals(end.counts().get(i).toString()))
                            throw new IOException("Invalid Relive terminal count for scan " + i);
                    return new Results(header.ts(), scans);
                }
                var row = Protocol.decode(line, Row.class);
                if (row.scan() < previous || row.scan() >= scans.size())
                    throw new IOException("Unexpected Relive scan index");
                Protocol.hex(row.entry().key(), false, 131072);
                Protocol.hex(row.entry().value(), true, 131072);
                scans.get(row.scan()).add(row.entry());
                previous = row.scan();
            }
        } catch (RuntimeException malformed) {
            throw new IOException("Malformed or incomplete Relive stream", malformed);
        }
        throw new IOException("Missing Relive terminal frame");
    }

    static final class Rejected extends IOException {
        private final int status;
        Rejected(int status, String body) {
            super("HTTP " + status + ": " + body);
            this.status = status;
        }
        int status() { return status; }
    }

    private String post(String path, Object request) throws IOException, InterruptedException {
        var message = HttpRequest.newBuilder(address.resolve(path)).timeout(timeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(Protocol.JSON.toJson(request))).build();
        var response = http.send(message, HttpResponse.BodyHandlers.ofByteArray());
        String body = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(response.body())).toString();
        if (response.statusCode() != 200) throw new Rejected(response.statusCode(), body);
        return body;
    }
}

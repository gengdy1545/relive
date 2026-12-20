package org.relive.compactor;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestStreamHandler;
import org.relive.MaintenanceDispatch;
import org.relive.ReliveClientConfig;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/** Worker role can read/write the dedicated EFS access point and object prefix only. */
public final class MaintenanceHandler implements RequestStreamHandler {
    @Override public void handleRequest(InputStream input, OutputStream output, Context context) throws IOException {
        var storage = new ReliveClientConfig.ObjectStorage(null, System.getenv("AWS_REGION"),
                System.getenv("RELIVE_BUCKET"), System.getenv("RELIVE_PREFIX"), false,
                "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN");
        String request = new String(input.readAllBytes(), StandardCharsets.UTF_8);
        String response = MaintenanceDispatch.worker(request, Path.of("/mnt/relive"), Path.of("/tmp"),
                storage, context.getRemainingTimeInMillis() - 5_000L);
        output.write(response.getBytes(StandardCharsets.UTF_8));
    }
}

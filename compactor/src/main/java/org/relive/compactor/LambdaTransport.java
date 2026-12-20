package org.relive.compactor;

import org.relive.MaintenanceDispatch;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.lambda.LambdaClient;
import software.amazon.awssdk.services.lambda.model.InvocationType;

import java.io.IOException;
import java.time.Duration;

/** One SDK call per attempt. The dispatcher owns retry and the metadata process owns the shard lease. */
final class LambdaTransport implements MaintenanceDispatch.Transport, AutoCloseable {
    private final LambdaClient client;
    private final String function;

    LambdaTransport(String function, String region) {
        this.function = function;
        client = LambdaClient.builder().region(Region.of(region))
                .overrideConfiguration(c -> c.retryStrategy(r -> r.maxAttempts(1)))
                .httpClientBuilder(ApacheHttpClient.builder().socketTimeout(Duration.ofMinutes(31))
                        .tcpKeepAlive(true).maxConnections(64)).build();
    }

    @Override public String invoke(String request, long remainingMillis) throws IOException {
        var payload = SdkBytes.fromUtf8String(request);
        if (payload.asByteArrayUnsafe().length > 6 * 1024 * 1024)
            throw new IOException("Maintenance request larger than synchronous invocation limit");
        try {
            var response = client.invoke(r -> r.functionName(function).invocationType(InvocationType.REQUEST_RESPONSE)
                    .payload(payload).overrideConfiguration(c -> c.apiCallTimeout(Duration.ofMillis(remainingMillis))));
            if (response.statusCode() != 200 || response.functionError() != null || response.payload() == null)
                throw new IOException("Lambda worker failed: " + response.functionError()
                        + ", request " + response.responseMetadata().requestId());
            return response.payload().asUtf8String();
        } catch (SdkException error) {
            throw new IOException("Lambda invocation failed: " + error.getMessage(), error);
        }
    }

    @Override public void close() { client.close(); }
}

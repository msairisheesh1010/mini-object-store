package io.github.msairisheesh.objectstore.node;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;

/** HTTP client for talking to storage nodes. Short timeouts so one slow node can't stall a request. */
public final class NodeClient {
    private final HttpClient http;
    private final Duration timeout;

    public NodeClient(Duration timeout) {
        this.timeout = timeout;
        this.http = HttpClient.newBuilder()
                .connectTimeout(timeout)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .proxy(HttpClient.Builder.NO_PROXY)
                .version(HttpClient.Version.HTTP_1_1)
                .build();
    }

    public void put(String address, String shardId, byte[] data) throws IOException {
        HttpResponse<Void> r = send(HttpRequest.newBuilder(uri(address, "/shards/" + shardId))
                .PUT(HttpRequest.BodyPublishers.ofByteArray(data)), HttpResponse.BodyHandlers.discarding());
        if (r.statusCode() != 201) throw new IOException("PUT " + shardId + " on " + address + " -> " + r.statusCode());
    }

    public Optional<byte[]> get(String address, String shardId) throws IOException {
        HttpResponse<byte[]> r = send(HttpRequest.newBuilder(uri(address, "/shards/" + shardId)).GET(),
                HttpResponse.BodyHandlers.ofByteArray());
        if (r.statusCode() == 404) return Optional.empty();
        if (r.statusCode() != 200) throw new IOException("GET " + shardId + " on " + address + " -> " + r.statusCode());
        return Optional.of(r.body());
    }

    public void delete(String address, String shardId) throws IOException {
        send(HttpRequest.newBuilder(uri(address, "/shards/" + shardId)).DELETE(), HttpResponse.BodyHandlers.discarding());
    }

    public List<String> list(String address) throws IOException {
        String body = send(HttpRequest.newBuilder(uri(address, "/shards")).GET(),
                HttpResponse.BodyHandlers.ofString()).body();
        return body.isBlank() ? List.of() : Arrays.asList(body.split("\n"));
    }

    public boolean healthy(String address) {
        try {
            return send(HttpRequest.newBuilder(uri(address, "/health")).GET(),
                    HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
        } catch (IOException e) {
            return false;
        }
    }

    private <T> HttpResponse<T> send(HttpRequest.Builder b, HttpResponse.BodyHandler<T> handler) throws IOException {
        try {
            return http.send(b.timeout(timeout).build(), handler);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted", e);
        }
    }

    private static URI uri(String address, String path) {
        return URI.create("http://" + address + path);
    }
}

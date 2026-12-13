package io.github.msairisheesh.objectstore.gateway;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.msairisheesh.objectstore.cluster.Membership;
import io.github.msairisheesh.objectstore.meta.MetadataStore;
import io.github.msairisheesh.objectstore.meta.ObjectMeta;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.Scheme;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

/**
 * Client-facing HTTP API.
 *
 * <pre>
 *   PUT    /objects/{key}?scheme=replicated|erasure   (default: erasure)
 *   GET    /objects/{key}
 *   DELETE /objects/{key}
 *   GET    /objects                                   list keys
 *   GET    /cluster                                   node states and counters (JSON)
 *   POST   /admin/repair?scrub=true|false             run a repair pass, returns a report (JSON)
 * </pre>
 */
public final class GatewayServer implements AutoCloseable {
    static {
        // Disable Nagle's algorithm in the JDK HTTP server. Without this, small responses wait ~40 ms
        // for a delayed ACK (headers and body go out as separate writes), which dominated read latency.
        System.setProperty("sun.net.httpserver.nodelay", "true");
    }

    private final HttpServer server;
    private final ObjectService objects;
    private final RepairService repair;
    private final Membership membership;
    private final MetadataStore metadata;

    public GatewayServer(int port, ObjectService objects, RepairService repair, Membership membership,
                         MetadataStore metadata) throws IOException {
        this.objects = objects;
        this.repair = repair;
        this.membership = membership;
        this.metadata = metadata;
        this.server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 256);
        server.createContext("/objects", ex -> handle(ex, this::objects));
        server.createContext("/cluster", ex -> handle(ex, this::cluster));
        server.createContext("/admin/repair", ex -> handle(ex, this::repairNow));
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    }

    public GatewayServer start() {
        server.start();
        return this;
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private interface Handler { void run(HttpExchange ex) throws IOException; }

    private static void handle(HttpExchange ex, Handler h) {
        try (ex) {
            h.run(ex);
        } catch (Exception e) {
            try {
                send(ex, 500, "text/plain", e.getMessage() == null ? e.toString() : e.getMessage());
            } catch (IOException ignored) {
                // client is gone
            }
        }
    }

    private void objects(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        String key = path.length() > "/objects/".length()
                ? URLDecoder.decode(path.substring("/objects/".length()), StandardCharsets.UTF_8) : "";
        switch (ex.getRequestMethod()) {
            case "PUT" -> {
                if (key.isEmpty()) { send(ex, 400, "text/plain", "missing key"); return; }
                Scheme scheme = query(ex, "scheme").map(s -> s.equalsIgnoreCase("replicated")
                        ? Scheme.REPLICATED : Scheme.ERASURE).orElse(Scheme.ERASURE);
                ObjectMeta m = objects.put(key, ex.getRequestBody().readAllBytes(), scheme);
                send(ex, 201, "application/json", String.format(
                        "{\"key\":\"%s\",\"version\":%d,\"size\":%d,\"scheme\":\"%s\",\"shards\":%d,\"sha256\":\"%s\"}",
                        json(m.key()), m.version(), m.size(), m.scheme(), m.shards().size(), m.sha256()));
            }
            case "GET" -> {
                if (key.isEmpty()) {
                    send(ex, 200, "text/plain", metadata.all().stream().map(ObjectMeta::key).sorted()
                            .collect(Collectors.joining("\n")));
                    return;
                }
                Optional<byte[]> data = objects.get(key);
                if (data.isEmpty()) { send(ex, 404, "text/plain", "not found"); return; }
                ex.getResponseHeaders().set("Content-Type", "application/octet-stream");
                ex.sendResponseHeaders(200, data.get().length == 0 ? -1 : data.get().length);
                if (data.get().length > 0) try (OutputStream os = ex.getResponseBody()) { os.write(data.get()); }
            }
            case "DELETE" -> send(ex, objects.delete(key) ? 204 : 404, "text/plain", "");
            default -> send(ex, 405, "text/plain", "method not allowed");
        }
    }

    private void cluster(HttpExchange ex) throws IOException {
        String nodes = membership.snapshot().entrySet().stream()
                .map(e -> "\"" + e.getKey() + "\":\"" + e.getValue() + "\"").collect(Collectors.joining(","));
        send(ex, 200, "application/json", String.format(
                "{\"nodes\":{%s},\"objects\":%d,\"degradedReads\":%d,\"corruptShardsDetected\":%d,\"shardsRebuilt\":%d}",
                nodes, metadata.size(), objects.degradedReads(), objects.corruptShardsDetected(),
                repair.totalShardsRebuilt()));
    }

    private void repairNow(HttpExchange ex) throws IOException {
        if (!ex.getRequestMethod().equals("POST")) { send(ex, 405, "text/plain", "use POST"); return; }
        boolean scrub = query(ex, "scrub").map(Boolean::parseBoolean).orElse(false);
        RepairService.Report r = repair.repairAll(scrub);
        send(ex, 200, "application/json", String.format(
                "{\"scanned\":%d,\"repaired\":%d,\"shardsRebuilt\":%d,\"bytesWritten\":%d,\"unrecoverable\":%d,\"millis\":%d}",
                r.scanned(), r.repaired(), r.shardsRebuilt(), r.bytesWritten(), r.unrecoverable(), r.millis()));
    }

    private static Optional<String> query(HttpExchange ex, String name) {
        String q = ex.getRequestURI().getQuery();
        if (q == null) return Optional.empty();
        for (String part : q.split("&")) {
            String[] kv = part.split("=", 2);
            if (kv[0].equals(name) && kv.length == 2) return Optional.of(kv[1]);
        }
        return Optional.empty();
    }

    private static String json(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static void send(HttpExchange ex, int status, String type, String body) throws IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", type);
        ex.sendResponseHeaders(status, b.length == 0 ? -1 : b.length);
        if (b.length > 0) try (OutputStream os = ex.getResponseBody()) { os.write(b); }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}

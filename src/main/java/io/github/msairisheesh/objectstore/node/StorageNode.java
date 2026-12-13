package io.github.msairisheesh.objectstore.node;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * One storage server. It knows nothing about objects, replication or erasure coding: it just
 * stores opaque shards by id on local disk. Keeping nodes this simple is what lets the gateway
 * place, move and rebuild shards freely.
 *
 * <pre>
 *   PUT    /shards/{id}   store bytes (atomic: temp file + rename)
 *   GET    /shards/{id}   read bytes, 404 if absent
 *   DELETE /shards/{id}
 *   GET    /shards        list ids, one per line
 *   GET    /health        "ok" plus used bytes
 * </pre>
 */
public final class StorageNode implements AutoCloseable {
    static {
        // Disable Nagle's algorithm in the JDK HTTP server. Without this, small responses wait ~40 ms
        // for a delayed ACK (headers and body go out as separate writes), which dominated read latency.
        System.setProperty("sun.net.httpserver.nodelay", "true");
    }

    private static final Pattern SAFE_ID = Pattern.compile("[A-Za-z0-9._-]{1,200}");

    private final String id;
    private final Path dir;
    private final HttpServer server;
    private final AtomicLong bytesStored = new AtomicLong();

    public StorageNode(String id, int port, Path dir) throws IOException {
        this.id = id;
        this.dir = Files.createDirectories(dir);
        try (Stream<Path> files = Files.list(this.dir)) {
            bytesStored.set(files.filter(Files::isRegularFile).mapToLong(p -> p.toFile().length()).sum());
        }
        this.server = HttpServer.create(new InetSocketAddress("0.0.0.0", port), 256);
        server.createContext("/shards", this::handleShards);
        server.createContext("/health", ex -> respond(ex, 200,
                ("ok " + id + " bytes=" + bytesStored.get()).getBytes(StandardCharsets.UTF_8)));
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    }

    public StorageNode start() {
        server.start();
        return this;
    }

    public String id() { return id; }

    public int port() { return server.getAddress().getPort(); }

    public String address() { return "127.0.0.1:" + port(); }

    public Path dir() { return dir; }

    @Override
    public void close() {
        server.stop(0);
    }

    private void handleShards(HttpExchange ex) throws IOException {
        try (ex) {
            serve(ex);
        } catch (IOException e) {
            // client went away mid-request; nothing useful to send back
        }
    }

    private void serve(HttpExchange ex) throws IOException {
        try {
            String path = ex.getRequestURI().getPath();
            String shardId = path.length() > "/shards/".length() ? path.substring("/shards/".length()) : "";
            String method = ex.getRequestMethod();

            if (shardId.isEmpty() && method.equals("GET")) {
                String list;
                try (Stream<Path> files = Files.list(dir)) {
                    list = files.map(p -> p.getFileName().toString()).filter(n -> !n.endsWith(".tmp"))
                            .sorted().collect(Collectors.joining("\n"));
                }
                respond(ex, 200, list.getBytes(StandardCharsets.UTF_8));
                return;
            }
            if (!SAFE_ID.matcher(shardId).matches()) { // blocks path traversal like ../../etc/passwd
                respond(ex, 400, "bad shard id".getBytes(StandardCharsets.UTF_8));
                return;
            }
            Path file = dir.resolve(shardId);
            switch (method) {
                case "PUT" -> {
                    Path tmp = dir.resolve(shardId + "." + Thread.currentThread().threadId() + ".tmp");
                    try (InputStream in = ex.getRequestBody()) {
                        Files.copy(in, tmp, StandardCopyOption.REPLACE_EXISTING);
                    }
                    long old = Files.exists(file) ? Files.size(file) : 0;
                    Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                    bytesStored.addAndGet(Files.size(file) - old);
                    respond(ex, 201, new byte[0]);
                }
                case "GET" -> {
                    if (!Files.exists(file)) respond(ex, 404, new byte[0]);
                    else respond(ex, 200, Files.readAllBytes(file));
                }
                case "DELETE" -> {
                    if (Files.exists(file)) bytesStored.addAndGet(-Files.size(file));
                    Files.deleteIfExists(file);
                    respond(ex, 204, null);
                }
                default -> respond(ex, 405, new byte[0]);
            }
        } catch (IOException e) {
            respond(ex, 500, e.toString().getBytes(StandardCharsets.UTF_8));
        }
    }

    private static void respond(HttpExchange ex, int status, byte[] body) throws IOException {
        if (body == null) {
            ex.sendResponseHeaders(status, -1);
            return;
        }
        ex.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        if (body.length > 0) try (OutputStream os = ex.getResponseBody()) {
            os.write(body);
        }
    }
}

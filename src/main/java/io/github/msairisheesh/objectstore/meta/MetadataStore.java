package io.github.msairisheesh.objectstore.meta;

import io.github.msairisheesh.objectstore.meta.ObjectMeta.Scheme;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.ShardRef;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Object metadata: an in-memory map backed by an append-only write-ahead log (WAL).
 *
 * <p>Every change is written and flushed to the log <em>before</em> it is applied in memory, so after
 * a crash the gateway rebuilds the exact same state by replaying the log. A torn last line (crash
 * mid-write) is detected and skipped.
 *
 * <pre>
 *   PUT  key64  size  sha256  scheme  version  idx:shardId:node:sha,idx:shardId:node:sha,...
 *   DEL  key64
 * </pre>
 */
public final class MetadataStore implements AutoCloseable {
    private final ConcurrentHashMap<String, ObjectMeta> objects = new ConcurrentHashMap<>();
    private final Path walPath;
    private final BufferedWriter wal;
    private int replayed;
    private int skippedCorrupt;

    /** In-memory only (tests, benchmarks). */
    public MetadataStore() {
        this.walPath = null;
        this.wal = null;
    }

    public MetadataStore(Path walPath) throws IOException {
        this.walPath = walPath;
        if (walPath.getParent() != null) Files.createDirectories(walPath.getParent());
        if (Files.exists(walPath)) replay();
        this.wal = Files.newBufferedWriter(walPath, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    public Optional<ObjectMeta> get(String key) {
        return Optional.ofNullable(objects.get(key));
    }

    public Collection<ObjectMeta> all() {
        return List.copyOf(objects.values());
    }

    public int size() {
        return objects.size();
    }

    public synchronized void put(ObjectMeta meta) {
        append(encode(meta));
        objects.put(meta.key(), meta);
    }

    public synchronized void remove(String key) {
        append("DEL\t" + b64(key));
        objects.remove(key);
    }

    /** Compare-and-set: only replace if the stored version is still {@code expectedVersion}. */
    public synchronized boolean replaceIfVersion(ObjectMeta meta, long expectedVersion) {
        ObjectMeta cur = objects.get(meta.key());
        if (cur == null || cur.version() != expectedVersion) return false;
        put(meta);
        return true;
    }

    public int replayedEntries() { return replayed; }

    public int skippedCorruptEntries() { return skippedCorrupt; }

    private void append(String line) {
        if (wal == null) return;
        try {
            wal.write(line);
            wal.write('\n');
            wal.flush();
        } catch (IOException e) {
            throw new UncheckedIOException("WAL write failed", e);
        }
    }

    private void replay() throws IOException {
        for (String line : Files.readAllLines(walPath, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            try {
                String[] f = line.split("\t", -1);
                if (f[0].equals("DEL")) objects.remove(unb64(f[1]));
                else if (f[0].equals("PUT") && f.length == 7) {
                    ObjectMeta m = decode(f);
                    objects.put(m.key(), m);
                } else throw new IllegalArgumentException("bad record");
                replayed++;
            } catch (RuntimeException e) {
                skippedCorrupt++; // torn write from a crash: ignore this line, keep going
            }
        }
    }

    static String encode(ObjectMeta m) {
        StringBuilder shards = new StringBuilder();
        for (ShardRef s : m.shards()) {
            if (!shards.isEmpty()) shards.append(',');
            shards.append(s.index()).append(':').append(s.shardId()).append(':')
                    .append(s.nodeId()).append(':').append(s.sha256());
        }
        return String.join("\t", "PUT", b64(m.key()), Long.toString(m.size()), m.sha256(),
                m.scheme().name(), Long.toString(m.version()), shards);
    }

    private static ObjectMeta decode(String[] f) {
        List<ShardRef> shards = new ArrayList<>();
        if (!f[6].isEmpty()) for (String s : f[6].split(",")) {
            String[] p = s.split(":");
            if (p.length != 4) throw new IllegalArgumentException("bad shard ref");
            shards.add(new ShardRef(Integer.parseInt(p[0]), p[1], p[2], p[3]));
        }
        return new ObjectMeta(unb64(f[1]), Long.parseLong(f[2]), f[3], Scheme.valueOf(f[4]),
                Long.parseLong(f[5]), List.copyOf(shards));
    }

    private static String b64(String s) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(s.getBytes(StandardCharsets.UTF_8));
    }

    private static String unb64(String s) {
        return new String(Base64.getUrlDecoder().decode(s), StandardCharsets.UTF_8);
    }

    @Override
    public void close() throws IOException {
        if (wal != null) wal.close();
    }
}

package io.github.msairisheesh.objectstore.gateway;

import io.github.msairisheesh.objectstore.cluster.Membership;
import io.github.msairisheesh.objectstore.ec.ReedSolomon;
import io.github.msairisheesh.objectstore.meta.MetadataStore;
import io.github.msairisheesh.objectstore.meta.ObjectMeta;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.Scheme;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.ShardRef;
import io.github.msairisheesh.objectstore.node.NodeClient;
import io.github.msairisheesh.objectstore.util.Hashing;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * The read and write path. Clients talk to this; it decides where bytes go and checks them on the way back.
 *
 * <p><b>Writes.</b> REPLICATED objects go to the first 3 live nodes on the ring and succeed once 2
 * acknowledge (write quorum). ERASURE objects are split into k data + m parity shards on k+m distinct
 * nodes and succeed once k+1 shards are stored, so even a just-written object survives one more failure.
 * Metadata is committed only after the quorum is met, so a failed write is never visible.
 *
 * <p><b>Reads.</b> Every shard is checked against its SHA-256 before use. Missing or corrupt pieces are
 * skipped (replication: try the next replica; erasure: decode from any k good shards), and the object
 * key is handed to the repair queue so the damage is fixed in the background (read repair).
 */
public final class ObjectService {
    public static final int REPLICAS = 3;
    public static final int WRITE_QUORUM = 2;

    private final Membership membership;
    private final MetadataStore metadata;
    private final NodeClient client;
    private final ReedSolomon rs;
    private final ExecutorService io = Executors.newVirtualThreadPerTaskExecutor();
    private volatile Consumer<String> repairQueue = key -> {};

    final AtomicLong degradedReads = new AtomicLong();
    final AtomicLong corruptShardsDetected = new AtomicLong();

    public ObjectService(Membership membership, MetadataStore metadata, NodeClient client, ReedSolomon rs) {
        this.membership = membership;
        this.metadata = metadata;
        this.client = client;
        this.rs = rs;
    }

    public void setRepairQueue(Consumer<String> queue) {
        this.repairQueue = queue;
    }

    public ReedSolomon codec() { return rs; }
    public long degradedReads() { return degradedReads.get(); }
    public long corruptShardsDetected() { return corruptShardsDetected.get(); }

    // ------------------------------------------------------------------ write
    public ObjectMeta put(String key, byte[] data, Scheme scheme) throws IOException {
        Optional<ObjectMeta> previous = metadata.get(key);
        long version = previous.map(m -> m.version() + 1).orElse(1L);
        String base = objectId(key) + ".v" + version;

        List<ShardRef> stored = scheme == Scheme.REPLICATED
                ? writeReplicas(key, base, data)
                : writeErasure(key, base, data);

        ObjectMeta meta = new ObjectMeta(key, data.length, Hashing.sha256Hex(data), scheme, version, stored);
        metadata.put(meta);
        previous.ifPresent(this::deleteShardsQuietly); // old version's bytes are garbage now
        if (stored.size() < (scheme == Scheme.REPLICATED ? REPLICAS : rs.totalShards())) repairQueue.accept(key);
        return meta;
    }

    private List<ShardRef> writeReplicas(String key, String base, byte[] data) throws IOException {
        List<String> targets = membership.ring().nodesFor(key, REPLICAS, membership::isUp);
        if (targets.size() < WRITE_QUORUM) throw new IOException("only " + targets.size() + " live nodes");
        String shardId = base + ".full";
        String sha = Hashing.sha256Hex(data);
        List<CompletableFuture<ShardRef>> writes = new ArrayList<>();
        for (int i = 0; i < targets.size(); i++) {
            int idx = i;
            String node = targets.get(i);
            writes.add(CompletableFuture.supplyAsync(() -> putOrNull(node, shardId, data)
                    ? new ShardRef(idx, shardId, node, sha) : null, io));
        }
        List<ShardRef> ok = collect(writes);
        if (ok.size() < WRITE_QUORUM) {
            deleteShardsQuietly(ok);
            throw new IOException("write quorum not met: " + ok.size() + "/" + WRITE_QUORUM);
        }
        return ok;
    }

    private List<ShardRef> writeErasure(String key, String base, byte[] data) throws IOException {
        int n = rs.totalShards();
        List<String> targets = membership.ring().nodesFor(key, n, membership::isUp);
        int needed = rs.dataShards() + 1;
        if (targets.size() < needed) throw new IOException("need " + needed + " live nodes, have " + targets.size());
        byte[][] shards = rs.encode(data);
        List<CompletableFuture<ShardRef>> writes = new ArrayList<>();
        for (int i = 0; i < targets.size(); i++) {
            int idx = i;
            String node = targets.get(i);
            String shardId = base + ".s" + idx;
            writes.add(CompletableFuture.supplyAsync(() -> putOrNull(node, shardId, shards[idx])
                    ? new ShardRef(idx, shardId, node, Hashing.sha256Hex(shards[idx])) : null, io));
        }
        List<ShardRef> ok = collect(writes);
        if (ok.size() < needed) {
            deleteShardsQuietly(ok);
            throw new IOException("erasure write quorum not met: " + ok.size() + "/" + needed);
        }
        return ok;
    }

    // ------------------------------------------------------------------ read
    public Optional<byte[]> get(String key) throws IOException {
        Optional<ObjectMeta> found = metadata.get(key);
        if (found.isEmpty()) return Optional.empty();
        ObjectMeta meta = found.get();
        byte[] data = meta.scheme() == Scheme.REPLICATED ? readReplicated(meta) : readErasure(meta);
        if (!Hashing.sha256Hex(data).equals(meta.sha256())) throw new IOException("end-to-end checksum mismatch for " + key);
        return Optional.of(data);
    }

    private byte[] readReplicated(ObjectMeta meta) throws IOException {
        boolean degraded = false;
        for (ShardRef ref : meta.shards()) {
            byte[] bytes = fetchVerified(ref);
            if (bytes != null) {
                if (degraded) onDegraded(meta.key());
                return bytes;
            }
            degraded = true;
        }
        repairQueue.accept(meta.key());
        throw new IOException("no healthy replica for " + meta.key());
    }

    private byte[] readErasure(ObjectMeta meta) throws IOException {
        byte[][] shards = new byte[rs.totalShards()][];
        List<CompletableFuture<Void>> reads = new ArrayList<>();
        for (ShardRef ref : meta.shards()) {
            reads.add(CompletableFuture.runAsync(() -> shards[ref.index()] = fetchVerified(ref), io));
        }
        CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new)).join();
        long present = Arrays.stream(shards).filter(s -> s != null).count();
        if (present < rs.totalShards()) onDegraded(meta.key());
        if (present < rs.dataShards()) {
            throw new IOException("object " + meta.key() + " unrecoverable: " + present + " of " + rs.dataShards() + " shards");
        }
        return rs.decode(shards, (int) meta.size());
    }

    /** Fetch a shard and verify its checksum. Returns null if the node is down, the shard is missing, or it is corrupt. */
    byte[] fetchVerified(ShardRef ref) {
        if (!membership.isUp(ref.nodeId())) return null;
        try {
            Optional<byte[]> bytes = client.get(membership.address(ref.nodeId()), ref.shardId());
            if (bytes.isEmpty()) return null;
            if (!Hashing.sha256Hex(bytes.get()).equals(ref.sha256())) {
                corruptShardsDetected.incrementAndGet();
                return null;
            }
            return bytes.get();
        } catch (IOException e) {
            return null;
        }
    }

    private void onDegraded(String key) {
        degradedReads.incrementAndGet();
        repairQueue.accept(key);
    }

    // ------------------------------------------------------------------ delete
    public boolean delete(String key) {
        Optional<ObjectMeta> meta = metadata.get(key);
        if (meta.isEmpty()) return false;
        metadata.remove(key);
        deleteShardsQuietly(meta.get());
        return true;
    }

    // ------------------------------------------------------------------ helpers
    boolean putOrNull(String node, String shardId, byte[] bytes) {
        try {
            client.put(membership.address(node), shardId, bytes);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private void deleteShardsQuietly(ObjectMeta meta) {
        deleteShardsQuietly(meta.shards());
    }

    void deleteShardsQuietly(List<ShardRef> refs) {
        for (ShardRef r : refs) {
            io.submit(() -> {
                try {
                    if (membership.isUp(r.nodeId())) client.delete(membership.address(r.nodeId()), r.shardId());
                } catch (IOException ignored) {
                    // orphaned shard; a garbage-collection sweep could reclaim it later
                }
            });
        }
    }

    private static List<ShardRef> collect(List<CompletableFuture<ShardRef>> futures) {
        List<ShardRef> out = new ArrayList<>();
        for (CompletableFuture<ShardRef> f : futures) {
            ShardRef r = f.join();
            if (r != null) out.add(r);
        }
        return out;
    }

    static String objectId(String key) {
        return Hashing.sha256Hex(key.getBytes(java.nio.charset.StandardCharsets.UTF_8)).substring(0, 16);
    }
}

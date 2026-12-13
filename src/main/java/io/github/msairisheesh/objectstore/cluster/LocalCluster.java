package io.github.msairisheesh.objectstore.cluster;

import io.github.msairisheesh.objectstore.ec.ReedSolomon;
import io.github.msairisheesh.objectstore.gateway.ObjectService;
import io.github.msairisheesh.objectstore.gateway.RepairService;
import io.github.msairisheesh.objectstore.meta.MetadataStore;
import io.github.msairisheesh.objectstore.node.NodeClient;
import io.github.msairisheesh.objectstore.node.StorageNode;
import io.github.msairisheesh.objectstore.ring.HashRing;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * A whole cluster in one JVM: N real storage nodes (each its own HTTP server and data directory),
 * membership, the object service and the repair service. Used by the demo, integration tests,
 * chaos tests and the benchmark. Nodes can be killed and restarted to simulate failures.
 */
public final class LocalCluster implements AutoCloseable {
    private final Path root;
    private final Map<String, StorageNode> nodes = new LinkedHashMap<>();
    private final Map<String, Integer> ports = new LinkedHashMap<>();
    public final Membership membership;
    public final MetadataStore metadata;
    public final ObjectService objects;
    public final RepairService repair;

    public LocalCluster(int nodeCount, int dataShards, int parityShards) throws IOException {
        this(nodeCount, dataShards, parityShards, Files.createTempDirectory("objstore-"));
    }

    public LocalCluster(int nodeCount, int dataShards, int parityShards, Path root) throws IOException {
        this.root = root;
        NodeClient client = new NodeClient(Duration.ofSeconds(2));
        this.membership = new Membership(new HashRing(64), client, 2);
        for (int i = 1; i <= nodeCount; i++) {
            String id = "node-" + i;
            StorageNode n = new StorageNode(id, 0, root.resolve(id)).start();
            nodes.put(id, n);
            ports.put(id, n.port());
            membership.addNode(id, n.address());
        }
        this.metadata = new MetadataStore(root.resolve("meta.wal"));
        this.objects = new ObjectService(membership, metadata, client, new ReedSolomon(dataShards, parityShards));
        this.repair = new RepairService(membership, metadata, objects, 16);
    }

    public List<String> nodeIds() {
        return new ArrayList<>(nodes.keySet());
    }

    public StorageNode node(String id) {
        return nodes.get(id);
    }

    /** Hard-stop a node (like pulling its power cable), then let the heartbeat notice. */
    public void kill(String id) {
        StorageNode n = nodes.get(id);
        if (n != null) n.close();
        membership.checkNow();
        membership.checkNow(); // failure threshold is 2 missed heartbeats
    }

    /** Bring a killed node back on the same port with its old data directory. */
    public void restart(String id) {
        try {
            nodes.get(id).close();
            StorageNode n = new StorageNode(id, ports.get(id), root.resolve(id)).start();
            nodes.put(id, n);
            membership.checkNow();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Flip one byte of a stored shard on disk, simulating silent bit rot. */
    public boolean corruptOneShard(String nodeId, String shardId) throws IOException {
        Path f = nodes.get(nodeId).dir().resolve(shardId);
        if (!Files.exists(f)) return false;
        byte[] b = Files.readAllBytes(f);
        if (b.length == 0) return false;
        b[b.length / 2] ^= (byte) 0xFF;
        Files.write(f, b);
        return true;
    }

    public long bytesOnDisk() throws IOException {
        try (Stream<Path> s = Files.walk(root)) {
            return s.filter(Files::isRegularFile).filter(p -> !p.getFileName().toString().endsWith(".wal"))
                    .mapToLong(p -> p.toFile().length()).sum();
        }
    }

    @Override
    public void close() throws IOException {
        repair.close();
        membership.close();
        nodes.values().forEach(StorageNode::close);
        metadata.close();
        try (Stream<Path> s = Files.walk(root)) {
            s.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        }
    }
}

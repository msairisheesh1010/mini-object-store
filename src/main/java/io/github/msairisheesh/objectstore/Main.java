package io.github.msairisheesh.objectstore;

import io.github.msairisheesh.objectstore.bench.Benchmark;
import io.github.msairisheesh.objectstore.cluster.LocalCluster;
import io.github.msairisheesh.objectstore.cluster.Membership;
import io.github.msairisheesh.objectstore.ec.ReedSolomon;
import io.github.msairisheesh.objectstore.gateway.GatewayServer;
import io.github.msairisheesh.objectstore.gateway.ObjectService;
import io.github.msairisheesh.objectstore.gateway.RepairService;
import io.github.msairisheesh.objectstore.meta.MetadataStore;
import io.github.msairisheesh.objectstore.node.NodeClient;
import io.github.msairisheesh.objectstore.node.StorageNode;
import io.github.msairisheesh.objectstore.ring.HashRing;

import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Entry point.
 *
 * <pre>
 *   node    --id node-1 --port 9001 --dir data/node-1
 *   gateway --port 8080 --nodes node-1=host:9001,node-2=host:9002,... [--k 4 --m 2] [--wal data/meta.wal]
 *   demo    --port 8080 [--nodes 8]          whole cluster in one process
 *   bench   [--objects 500 --size 262144]    throughput, latency, overhead and recovery numbers
 * </pre>
 */
public final class Main {
    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.err.println("usage: (node|gateway|demo|bench) [options]");
            System.exit(2);
        }
        Map<String, String> o = options(args);
        switch (args[0]) {
            case "node" -> {
                StorageNode n = new StorageNode(o.get("id"), Integer.parseInt(o.getOrDefault("port", "9001")),
                        Path.of(o.getOrDefault("dir", "data/" + o.get("id")))).start();
                System.out.println("storage node " + n.id() + " listening on :" + n.port());
            }
            case "gateway" -> {
                int k = Integer.parseInt(o.getOrDefault("k", "4"));
                int m = Integer.parseInt(o.getOrDefault("m", "2"));
                NodeClient client = new NodeClient(Duration.ofSeconds(2));
                Membership membership = new Membership(new HashRing(64), client, 2);
                for (String spec : o.get("nodes").split(",")) {
                    String[] kv = spec.split("=", 2);
                    membership.addNode(kv[0], kv[1]);
                }
                MetadataStore meta = new MetadataStore(Path.of(o.getOrDefault("wal", "data/meta.wal")));
                ObjectService objects = new ObjectService(membership, meta, client, new ReedSolomon(k, m));
                RepairService repair = new RepairService(membership, meta, objects, 16);
                repair.enableAutoRepair();
                membership.startHeartbeats(Duration.ofMillis(500));
                GatewayServer g = new GatewayServer(Integer.parseInt(o.getOrDefault("port", "8080")),
                        objects, repair, membership, meta).start();
                System.out.printf("gateway on :%d, %d nodes, RS(%d,%d), %d objects recovered from WAL%n",
                        g.port(), membership.snapshot().size(), k, m, meta.size());
            }
            case "demo" -> {
                LocalCluster c = new LocalCluster(Integer.parseInt(o.getOrDefault("nodes", "8")), 4, 2);
                c.repair.enableAutoRepair();
                c.membership.startHeartbeats(Duration.ofMillis(500));
                GatewayServer g = new GatewayServer(Integer.parseInt(o.getOrDefault("port", "8080")),
                        c.objects, c.repair, c.membership, c.metadata).start();
                System.out.println("demo cluster: " + c.nodeIds() + ", gateway on http://localhost:" + g.port());
                c.nodeIds().forEach(id -> System.out.println("  " + id + " -> :" + c.node(id).port()));
            }
            case "bench" -> Benchmark.run(Integer.parseInt(o.getOrDefault("objects", "500")),
                    Integer.parseInt(o.getOrDefault("size", "262144")));
            default -> {
                System.err.println("unknown mode " + args[0]);
                System.exit(2);
            }
        }
    }

    private static Map<String, String> options(String[] args) {
        Map<String, String> o = new HashMap<>();
        for (int i = 1; i + 1 < args.length; i += 2) o.put(args[i].replaceFirst("^--", ""), args[i + 1]);
        return o;
    }
}

package io.github.msairisheesh.objectstore;

import io.github.msairisheesh.objectstore.cluster.LocalCluster;
import io.github.msairisheesh.objectstore.gateway.GatewayServer;
import io.github.msairisheesh.objectstore.gateway.RepairService;
import io.github.msairisheesh.objectstore.meta.ObjectMeta;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.Scheme;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.ShardRef;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.util.HashSet;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Real nodes, real HTTP, real disk. */
class ClusterIntegrationTest {
    private LocalCluster c;

    @BeforeEach
    void start() throws IOException {
        c = new LocalCluster(6, 4, 2);
    }

    @AfterEach
    void stop() throws IOException {
        c.close();
    }

    private static byte[] bytes(int n, long seed) {
        byte[] b = new byte[n];
        new Random(seed).nextBytes(b);
        return b;
    }

    @Test
    void putAndGetBothSchemes() throws IOException {
        byte[] data = bytes(300_001, 1);
        ObjectMeta r = c.objects.put("a/replicated", data, Scheme.REPLICATED);
        ObjectMeta e = c.objects.put("a/erasure", data, Scheme.ERASURE);
        assertEquals(3, r.shards().size());
        assertEquals(6, e.shards().size());
        assertEquals(6, e.shards().stream().map(ShardRef::nodeId).distinct().count(), "EC shards on distinct nodes");
        assertArrayEquals(data, c.objects.get("a/replicated").orElseThrow());
        assertArrayEquals(data, c.objects.get("a/erasure").orElseThrow());
        assertFalse(c.objects.get("missing").isPresent());
    }

    @Test
    void erasureCodingUsesHalfTheSpaceOfReplication() throws IOException {
        byte[] data = bytes(400_000, 2);
        c.objects.put("r", data, Scheme.REPLICATED);
        long afterReplicated = c.bytesOnDisk();
        c.objects.put("e", data, Scheme.ERASURE);
        long erasureBytes = c.bytesOnDisk() - afterReplicated;
        assertEquals(3.0, afterReplicated / (double) data.length, 0.01);
        assertEquals(1.5, erasureBytes / (double) data.length, 0.01);
    }

    @Test
    void overwriteBumpsVersionAndRemovesOldShards() throws Exception {
        c.objects.put("k", bytes(1000, 3), Scheme.ERASURE);
        ObjectMeta v2 = c.objects.put("k", bytes(2000, 4), Scheme.ERASURE);
        assertEquals(2L, v2.version());
        assertArrayEquals(bytes(2000, 4), c.objects.get("k").orElseThrow());
        Thread.sleep(200); // old-version deletes are asynchronous
        for (String id : c.nodeIds()) {
            try (var files = Files.list(c.node(id).dir())) {
                assertTrue(files.noneMatch(p -> p.getFileName().toString().contains(".v1.")), "v1 shard left on " + id);
            }
        }
    }

    @Test
    void readsSurviveTwoNodeFailures() throws IOException {
        for (int i = 0; i < 40; i++) {
            c.objects.put("e" + i, bytes(10_000 + i, i), Scheme.ERASURE);
            c.objects.put("r" + i, bytes(10_000 + i, i), Scheme.REPLICATED);
        }
        c.kill("node-1");
        c.kill("node-4");
        for (int i = 0; i < 40; i++) {
            assertArrayEquals(bytes(10_000 + i, i), c.objects.get("e" + i).orElseThrow());
            assertArrayEquals(bytes(10_000 + i, i), c.objects.get("r" + i).orElseThrow());
        }
        assertTrue(c.objects.degradedReads() > 0);
    }

    @Test
    void repairRestoresFullRedundancyAfterNodeLoss() throws Exception {
        c.close();
        c = new LocalCluster(7, 4, 2); // 6 shards need 6 distinct live nodes after one failure
        for (int i = 0; i < 30; i++) {
            c.objects.put("e" + i, bytes(5000, i), Scheme.ERASURE);
            c.objects.put("r" + i, bytes(5000, i), Scheme.REPLICATED);
        }
        c.kill("node-3");
        RepairService.Report report = c.repair.repairAll(false);
        assertEquals(0, report.unrecoverable());
        assertTrue(report.shardsRebuilt() > 0);
        for (ObjectMeta m : c.metadata.all()) {
            int expected = m.scheme() == Scheme.REPLICATED ? 3 : 6;
            assertEquals(expected, m.shards().size(), m.key());
            assertTrue(m.shards().stream().noneMatch(s -> s.nodeId().equals("node-3")), m.key() + " still on dead node");
            Set<String> nodes = new HashSet<>();
            m.shards().forEach(s -> nodes.add(s.nodeId()));
            assertEquals(expected, nodes.size(), "pieces of " + m.key() + " must stay on distinct nodes");
        }
        // Full redundancy again: now survive two *more* failures.
        c.kill("node-1");
        c.kill("node-6");
        for (int i = 0; i < 30; i++) assertArrayEquals(bytes(5000, i), c.objects.get("r" + i).orElseThrow());
        for (int i = 0; i < 30; i++) assertArrayEquals(bytes(5000, i), c.objects.get("e" + i).orElseThrow());
    }

    @Test
    void nodeFailureEventTriggersAutomaticRebuild() throws Exception {
        c.close();
        c = new LocalCluster(7, 4, 2);
        c.repair.enableAutoRepair();
        for (int i = 0; i < 20; i++) c.objects.put("auto" + i, bytes(3000, i), Scheme.ERASURE);
        c.kill("node-2"); // heartbeat marks it DOWN -> listener schedules a rebuild, no manual call
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline && c.metadata.all().stream().anyMatch(
                m -> m.shards().stream().anyMatch(s -> s.nodeId().equals("node-2")))) {
            Thread.sleep(20);
        }
        for (ObjectMeta m : c.metadata.all()) {
            assertEquals(6, m.shards().size(), m.key());
            assertTrue(m.shards().stream().noneMatch(s -> s.nodeId().equals("node-2")), m.key());
        }
    }

    @Test
    void corruptShardIsDetectedAndHealedByReadRepair() throws Exception {
        byte[] data = bytes(64_000, 9);
        ObjectMeta m = c.objects.put("rot", data, Scheme.ERASURE);
        ShardRef victim = m.shards().get(2);
        assertTrue(c.corruptOneShard(victim.nodeId(), victim.shardId()));

        assertArrayEquals(data, c.objects.get("rot").orElseThrow()); // still correct, decoded around the bad shard
        assertEquals(1L, c.objects.corruptShardsDetected());
        c.repair.awaitIdle(5000);

        ObjectMeta healed = c.metadata.get("rot").orElseThrow();
        assertEquals(6, healed.shards().size());
        ShardRef replacement = healed.shards().stream().filter(s -> s.index() == 2).findFirst().orElseThrow();
        assertEquals(victim.sha256(), replacement.sha256(), "rebuilt shard must be bit-identical to the original");
        long before = c.objects.corruptShardsDetected();
        assertArrayEquals(data, c.objects.get("rot").orElseThrow());
        assertEquals(before, c.objects.corruptShardsDetected(), "no corruption left after repair");
    }

    @Test
    void scrubFindsSilentCorruptionWithoutAnyRead() throws Exception {
        ObjectMeta m = c.objects.put("quiet", bytes(9000, 5), Scheme.REPLICATED);
        c.corruptOneShard(m.shards().get(0).nodeId(), m.shards().get(0).shardId());
        RepairService.Report r = c.repair.repairAll(true);
        assertEquals(1, r.repaired());
        assertEquals(1, r.shardsRebuilt());
        assertEquals(3, c.metadata.get("quiet").orElseThrow().shards().size());
    }

    @Test
    void losingMoreThanParityIsReportedNotSilentlyWrong() throws IOException {
        c.objects.put("fragile", bytes(5000, 6), Scheme.ERASURE);
        c.kill("node-1");
        c.kill("node-2");
        c.kill("node-3");
        IOException e = assertThrows(IOException.class, () -> c.objects.get("fragile"));
        assertTrue(e.getMessage().contains("unrecoverable"));
    }

    @Test
    void writesStillSucceedWithOneNodeDown() throws IOException {
        c.kill("node-2");
        byte[] data = bytes(20_000, 8);
        ObjectMeta m = c.objects.put("during-outage", data, Scheme.ERASURE);
        assertTrue(m.shards().stream().noneMatch(s -> s.nodeId().equals("node-2")));
        assertArrayEquals(data, c.objects.get("during-outage").orElseThrow());
    }

    @Test
    void restartedNodeRejoins() throws IOException {
        c.kill("node-5");
        assertFalse(c.membership.isUp("node-5"));
        c.restart("node-5");
        assertTrue(c.membership.isUp("node-5"));
    }

    @Test
    void httpApiEndToEnd() throws Exception {
        try (GatewayServer g = new GatewayServer(0, c.objects, c.repair, c.membership, c.metadata).start()) {
            HttpClient http = HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build();
            String base = "http://127.0.0.1:" + g.port();
            byte[] data = bytes(12_345, 11);
            HttpResponse<String> put = http.send(HttpRequest.newBuilder(URI.create(base + "/objects/docs%2Freport.pdf?scheme=replicated"))
                    .PUT(HttpRequest.BodyPublishers.ofByteArray(data)).build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(201, put.statusCode());
            assertTrue(put.body().contains("\"scheme\":\"REPLICATED\""));

            HttpResponse<byte[]> get = http.send(HttpRequest.newBuilder(URI.create(base + "/objects/docs%2Freport.pdf")).build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            assertEquals(200, get.statusCode());
            assertArrayEquals(data, get.body());

            HttpResponse<String> status = http.send(HttpRequest.newBuilder(URI.create(base + "/cluster")).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertTrue(status.body().contains("\"node-1\":\"UP\""));

            HttpResponse<String> repair = http.send(HttpRequest.newBuilder(URI.create(base + "/admin/repair?scrub=true"))
                    .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
            assertTrue(repair.body().contains("\"unrecoverable\":0"));

            assertEquals(204, http.send(HttpRequest.newBuilder(URI.create(base + "/objects/docs%2Freport.pdf")).DELETE().build(),
                    HttpResponse.BodyHandlers.discarding()).statusCode());
            assertEquals(404, http.send(HttpRequest.newBuilder(URI.create(base + "/objects/docs%2Freport.pdf")).build(),
                    HttpResponse.BodyHandlers.discarding()).statusCode());
        }
    }
}

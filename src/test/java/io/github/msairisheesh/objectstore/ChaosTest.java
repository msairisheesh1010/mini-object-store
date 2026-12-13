package io.github.msairisheesh.objectstore;

import io.github.msairisheesh.objectstore.cluster.LocalCluster;
import io.github.msairisheesh.objectstore.meta.ObjectMeta;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.Scheme;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Randomised failure injection. Each round kills random nodes, corrupts random shards, keeps
 * writing and reading, then repairs and brings nodes back. The invariant: no acknowledged write
 * is ever lost or returned wrong.
 */
class ChaosTest {

    @Test
    void noAcknowledgedWriteIsEverLost() throws Exception {
        Random rnd = new Random(2026);
        Map<String, byte[]> truth = new HashMap<>();
        try (LocalCluster c = new LocalCluster(7, 4, 2)) {
            for (int i = 0; i < 80; i++) write(c, truth, rnd, "seed-" + i);

            for (int round = 0; round < 12; round++) {
                // Stay inside the fault budget (any 2 pieces of an object may be lost), but use all of it:
                // even rounds kill 2 nodes at once; odd rounds kill 1 node AND rot one shard in several objects.
                List<String> victims = new ArrayList<>(c.nodeIds());
                java.util.Collections.shuffle(victims, rnd);
                int kills = round % 2 == 0 ? 2 : 1;
                for (int k = 0; k < kills; k++) c.kill(victims.get(k));

                if (kills == 1) {
                    List<ObjectMeta> all = new ArrayList<>(c.metadata.all());
                    java.util.Collections.shuffle(all, rnd);
                    for (ObjectMeta m : all.subList(0, 5)) {
                        var ref = m.shards().get(rnd.nextInt(m.shards().size()));
                        if (c.membership.isUp(ref.nodeId())) c.corruptOneShard(ref.nodeId(), ref.shardId());
                    }
                }

                // Keep serving traffic while degraded.
                for (int i = 0; i < 10; i++) write(c, truth, rnd, "r" + round + "-" + i);
                for (var e : truth.entrySet()) {
                    assertArrayEquals(e.getValue(), c.objects.get(e.getKey()).orElseThrow(), "round " + round + " " + e.getKey());
                }

                // Heal: rebuild everything, then bring the nodes back.
                c.repair.awaitIdle(10_000);
                assertEquals(0, c.repair.repairAll(true).unrecoverable(), "round " + round);
                for (int k = 0; k < kills; k++) c.restart(victims.get(k));
                // With nodes back there is room again: objects rebuilt onto too few nodes get their
                // missing pieces now (enableAutoRepair() does this on the node-up event in production).
                assertEquals(0, c.repair.repairAll(false).unrecoverable());
                for (ObjectMeta m : c.metadata.all()) {
                    assertEquals(m.scheme() == Scheme.REPLICATED ? 3 : 6, m.shards().size(), "full redundancy: " + m.key());
                }
            }

            for (var e : truth.entrySet()) assertArrayEquals(e.getValue(), c.objects.get(e.getKey()).orElseThrow());
        }
    }

    private static void write(LocalCluster c, Map<String, byte[]> truth, Random rnd, String key) throws Exception {
        byte[] data = new byte[1 + rnd.nextInt(50_000)];
        rnd.nextBytes(data);
        c.objects.put(key, data, rnd.nextBoolean() ? Scheme.ERASURE : Scheme.REPLICATED);
        truth.put(key, data);
    }
}

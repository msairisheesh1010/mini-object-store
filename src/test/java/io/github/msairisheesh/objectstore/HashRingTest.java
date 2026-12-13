package io.github.msairisheesh.objectstore;

import io.github.msairisheesh.objectstore.ring.HashRing;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HashRingTest {
    private static final List<String> SIX = List.of("node-1", "node-2", "node-3", "node-4", "node-5", "node-6");

    @Test
    void placementIsDeterministicAndDistinct() {
        HashRing a = new HashRing(64, SIX);
        HashRing b = new HashRing(64, SIX);
        for (int i = 0; i < 500; i++) {
            List<String> nodes = a.nodesFor("key-" + i, 3);
            assertEquals(nodes, b.nodesFor("key-" + i, 3));
            assertEquals(3, new HashSet<>(nodes).size(), "replicas must be on distinct nodes");
        }
    }

    @Test
    void loadIsBalancedWithVirtualNodes() {
        HashRing ring = new HashRing(128, SIX);
        Map<String, Integer> load = new HashMap<>();
        int keys = 60_000;
        for (int i = 0; i < keys; i++) load.merge(ring.nodesFor("obj-" + i, 1).get(0), 1, Integer::sum);
        double expected = keys / 6.0;
        for (int n : load.values()) {
            assertTrue(Math.abs(n - expected) / expected < 0.25, "node load " + n + " vs expected " + expected);
        }
    }

    @Test
    void addingANodeMovesOnlyAboutOneSeventhOfKeys() {
        HashRing ring = new HashRing(128, SIX);
        int keys = 20_000;
        String[] before = new String[keys];
        for (int i = 0; i < keys; i++) before[i] = ring.nodesFor("obj-" + i, 1).get(0);
        ring.addNode("node-7");
        int moved = 0;
        for (int i = 0; i < keys; i++) {
            String now = ring.nodesFor("obj-" + i, 1).get(0);
            if (!now.equals(before[i])) {
                moved++;
                assertEquals("node-7", now, "keys may only move to the new node");
            }
        }
        double fraction = moved / (double) keys;
        assertTrue(fraction > 0.09 && fraction < 0.20, "moved fraction " + fraction);
    }

    @Test
    void skipsNodesRejectedByPredicate() {
        HashRing ring = new HashRing(64, SIX);
        for (int i = 0; i < 200; i++) {
            List<String> nodes = ring.nodesFor("k" + i, 3, n -> !n.equals("node-3"));
            assertFalse(nodes.contains("node-3"));
            assertEquals(3, nodes.size());
        }
    }

    @Test
    void askingForMoreNodesThanExistReturnsAll() {
        HashRing ring = new HashRing(16, List.of("a", "b"));
        assertEquals(2, ring.nodesFor("x", 5).size());
    }
}

package io.github.msairisheesh.objectstore.ring;

import io.github.msairisheesh.objectstore.util.Hashing;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.Predicate;

/**
 * Consistent hashing with virtual nodes.
 *
 * <p>Each physical node is placed on the ring {@code vnodes} times. A key is stored on the first
 * N distinct physical nodes found walking clockwise from the key's position. Adding or removing a
 * node only moves roughly 1/N of the keys, and virtual nodes keep the load even.
 */
public final class HashRing {
    private final int vnodes;
    private final NavigableMap<Long, String> ring = new ConcurrentSkipListMap<>();

    public HashRing(int vnodes) {
        if (vnodes < 1) throw new IllegalArgumentException("vnodes must be >= 1");
        this.vnodes = vnodes;
    }

    public HashRing(int vnodes, Collection<String> nodes) {
        this(vnodes);
        nodes.forEach(this::addNode);
    }

    public void addNode(String nodeId) {
        for (int i = 0; i < vnodes; i++) ring.put(Hashing.ringPosition(nodeId + "#" + i), nodeId);
    }

    public void removeNode(String nodeId) {
        ring.values().removeIf(nodeId::equals);
    }

    public Set<String> nodes() {
        return new LinkedHashSet<>(ring.values());
    }

    /** First {@code count} distinct nodes clockwise from {@code key}. */
    public List<String> nodesFor(String key, int count) {
        return nodesFor(key, count, n -> true);
    }

    /** Same as {@link #nodesFor(String, int)} but skips nodes rejected by {@code allowed} (e.g. dead ones). */
    public List<String> nodesFor(String key, int count, Predicate<String> allowed) {
        List<String> out = new ArrayList<>(count);
        if (ring.isEmpty()) return out;
        long pos = Hashing.ringPosition(key);
        for (Map.Entry<Long, String> e : walk(pos)) {
            String n = e.getValue();
            if (!out.contains(n) && allowed.test(n)) {
                out.add(n);
                if (out.size() == count) break;
            }
        }
        return out;
    }

    private Iterable<Map.Entry<Long, String>> walk(long from) {
        List<Map.Entry<Long, String>> order = new ArrayList<>(ring.tailMap(from, true).entrySet());
        order.addAll(ring.headMap(from, false).entrySet());
        return order;
    }
}

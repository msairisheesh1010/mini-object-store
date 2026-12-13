package io.github.msairisheesh.objectstore.cluster;

import io.github.msairisheesh.objectstore.node.NodeClient;
import io.github.msairisheesh.objectstore.ring.HashRing;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Tracks which storage nodes exist and which are alive.
 *
 * <p>A background heartbeat pings every node's /health endpoint. A node is declared DOWN after
 * {@code failureThreshold} consecutive missed heartbeats (so one dropped packet doesn't trigger a
 * rebuild) and UP again after one successful ping. Listeners are told when a node goes down (rebuild
 * its shards elsewhere) and when it comes back (spare capacity: finish any repairs that had nowhere to go).
 */
public final class Membership implements AutoCloseable {
    public enum State { UP, DOWN }

    private final Map<String, String> addresses = new ConcurrentHashMap<>();
    private final Map<String, State> states = new ConcurrentHashMap<>();
    private final Map<String, Integer> misses = new ConcurrentHashMap<>();
    private final List<Consumer<String>> downListeners = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final List<Consumer<String>> upListeners = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final HashRing ring;
    private final NodeClient client;
    private final int failureThreshold;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "heartbeat");
        t.setDaemon(true);
        return t;
    });

    public Membership(HashRing ring, NodeClient client, int failureThreshold) {
        this.ring = ring;
        this.client = client;
        this.failureThreshold = failureThreshold;
    }

    public void addNode(String nodeId, String address) {
        addresses.put(nodeId, address);
        states.put(nodeId, State.UP);
        misses.put(nodeId, 0);
        ring.addNode(nodeId);
    }

    public void startHeartbeats(Duration interval) {
        scheduler.scheduleAtFixedRate(this::checkNow, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Run one heartbeat round synchronously (also used by tests to avoid sleeping). */
    public void checkNow() {
        addresses.entrySet().parallelStream().forEach(e -> {
            String id = e.getKey();
            if (client.healthy(e.getValue())) {
                misses.put(id, 0);
                if (states.put(id, State.UP) == State.DOWN) upListeners.forEach(l -> l.accept(id));
            } else {
                int n = misses.merge(id, 1, Integer::sum);
                if (n >= failureThreshold && states.put(id, State.DOWN) == State.UP) {
                    downListeners.forEach(l -> l.accept(id));
                }
            }
        });
    }

    public void onNodeDown(Consumer<String> listener) {
        downListeners.add(listener);
    }

    /** Called when a DOWN node answers again, so objects that were left short of redundancy can be topped up. */
    public void onNodeUp(Consumer<String> listener) {
        upListeners.add(listener);
    }

    public boolean isUp(String nodeId) {
        return states.get(nodeId) == State.UP;
    }

    public String address(String nodeId) {
        String a = addresses.get(nodeId);
        if (a == null) throw new IllegalArgumentException("unknown node " + nodeId);
        return a;
    }

    public HashRing ring() {
        return ring;
    }

    public Set<String> liveNodes() {
        return states.entrySet().stream().filter(e -> e.getValue() == State.UP)
                .map(Map.Entry::getKey).collect(Collectors.toSet());
    }

    public Map<String, State> snapshot() {
        return new LinkedHashMap<>(new java.util.TreeMap<>(states));
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}

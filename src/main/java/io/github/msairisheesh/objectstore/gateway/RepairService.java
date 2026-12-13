package io.github.msairisheesh.objectstore.gateway;

import io.github.msairisheesh.objectstore.cluster.Membership;
import io.github.msairisheesh.objectstore.ec.ReedSolomon;
import io.github.msairisheesh.objectstore.meta.MetadataStore;
import io.github.msairisheesh.objectstore.meta.ObjectMeta;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.Scheme;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.ShardRef;
import io.github.msairisheesh.objectstore.util.Hashing;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Self-healing. Brings every object back to full redundancy after nodes die or shards rot.
 *
 * <p>Two triggers:
 * <ul>
 *   <li><b>Node failure:</b> when membership marks a node DOWN, every object with a shard on it is
 *       rebuilt onto other live nodes ({@link #repairAll(boolean)} with {@code scrub=false}; cheap, it
 *       only reads metadata to find affected objects).</li>
 *   <li><b>Read repair / scrub:</b> a read that hits a missing or corrupt shard queues the key; a scrub
 *       ({@code scrub=true}) re-reads and re-checksums every shard to catch silent bit rot.</li>
 * </ul>
 *
 * <p>Repairs run with bounded concurrency so rebuilding after a failure doesn't starve client traffic,
 * and metadata is updated with compare-and-set on the version so a concurrent overwrite always wins.
 */
public final class RepairService implements AutoCloseable {
    public record Report(int scanned, int repaired, int shardsRebuilt, long bytesWritten, int unrecoverable, long millis) {}

    private final Membership membership;
    private final MetadataStore metadata;
    private final ObjectService objects;
    private final ReedSolomon rs;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore concurrency;
    private final LinkedBlockingQueue<String> queue = new LinkedBlockingQueue<>();
    private final Thread queueWorker;
    private final AtomicLong totalShardsRebuilt = new AtomicLong();
    private volatile boolean readRepairEnabled = true;
    private final java.util.concurrent.atomic.AtomicInteger pending = new java.util.concurrent.atomic.AtomicInteger();

    public RepairService(Membership membership, MetadataStore metadata, ObjectService objects, int maxConcurrentRepairs) {
        this.membership = membership;
        this.metadata = metadata;
        this.objects = objects;
        this.rs = objects.codec();
        this.concurrency = new Semaphore(maxConcurrentRepairs);
        objects.setRepairQueue(key -> {
            if (!readRepairEnabled) return;
            pending.incrementAndGet();
            queue.offer(key);
        });
        this.queueWorker = Thread.ofVirtual().name("read-repair").start(this::drainQueue);
    }

    /** Wire automatic repair to membership changes: rebuild when a node dies, top up when one returns. */
    public void enableAutoRepair() {
        membership.onNodeDown(node -> workers.submit(() -> repairAll(false)));
        membership.onNodeUp(node -> workers.submit(() -> repairAll(false)));
    }

    /** Turn read repair off/on (the benchmark disables it to time the rebuild pass on its own). */
    public void setReadRepairEnabled(boolean enabled) {
        this.readRepairEnabled = enabled;
    }

    public long totalShardsRebuilt() {
        return totalShardsRebuilt.get();
    }

    public Report repairAll(boolean scrub) {
        long t0 = System.nanoTime();
        Collection<ObjectMeta> all = metadata.all();
        List<Future<Result>> futures = new ArrayList<>();
        for (ObjectMeta m : all) {
            if (!scrub && m.shards().stream().allMatch(r -> membership.isUp(r.nodeId())) && isComplete(m)) continue;
            futures.add(workers.submit(() -> {
                concurrency.acquire();
                try {
                    return repair(m.key(), scrub);
                } finally {
                    concurrency.release();
                }
            }));
        }
        int repaired = 0, rebuilt = 0, lost = 0;
        long bytes = 0;
        for (Future<Result> f : futures) {
            try {
                Result r = f.get();
                if (r.rebuilt > 0) repaired++;
                rebuilt += r.rebuilt;
                bytes += r.bytes;
                if (r.unrecoverable) lost++;
            } catch (Exception e) {
                lost++;
            }
        }
        return new Report(all.size(), repaired, rebuilt, bytes, lost, (System.nanoTime() - t0) / 1_000_000);
    }

    private record Result(int rebuilt, long bytes, boolean unrecoverable) {
        static final Result NONE = new Result(0, 0, false);
    }

    private boolean isComplete(ObjectMeta m) {
        return m.shards().size() == (m.scheme() == Scheme.REPLICATED ? ObjectService.REPLICAS : rs.totalShards());
    }

    /** Repair one object. With {@code verify}, every shard is re-read and checksummed, not just checked for node liveness. */
    Result repair(String key, boolean verify) {
        Optional<ObjectMeta> found = metadata.get(key);
        if (found.isEmpty()) return Result.NONE;
        ObjectMeta meta = found.get();

        // 1. Which pieces are still good?
        List<ShardRef> good = new ArrayList<>();
        List<ShardRef> bad = new ArrayList<>();
        byte[][] shardBytes = new byte[meta.scheme() == Scheme.REPLICATED ? 1 : rs.totalShards()][];
        for (ShardRef ref : meta.shards()) {
            boolean needBytes = verify || meta.scheme() == Scheme.ERASURE || shardBytes[0] == null;
            if (!membership.isUp(ref.nodeId())) { bad.add(ref); continue; }
            if (!needBytes) { good.add(ref); continue; }
            byte[] b = objects.fetchVerified(ref);
            if (b == null) { bad.add(ref); continue; }
            good.add(ref);
            if (meta.scheme() == Scheme.REPLICATED) shardBytes[0] = b; else shardBytes[ref.index()] = b;
        }

        int target = meta.scheme() == Scheme.REPLICATED ? ObjectService.REPLICAS : rs.totalShards();
        if (good.size() >= target && bad.isEmpty()) return Result.NONE;

        // 2. Rebuild what's missing onto live nodes that don't already hold a piece of this object.
        Set<String> used = new HashSet<>();
        good.forEach(r -> used.add(r.nodeId()));
        List<ShardRef> added = new ArrayList<>();
        long bytes = 0;

        if (meta.scheme() == Scheme.REPLICATED) {
            if (shardBytes[0] == null) return new Result(0, 0, true);
            int missing = target - good.size();
            List<String> candidates = placementCandidates(key, used, bad);
            String shardId = meta.shards().get(0).shardId();
            int nextIdx = meta.shards().stream().mapToInt(ShardRef::index).max().orElse(0) + 1;
            for (String node : candidates) {
                if (added.size() == missing) break;
                if (objects.putOrNull(node, shardId, shardBytes[0])) {
                    added.add(new ShardRef(nextIdx++, shardId, node, meta.sha256()));
                    bytes += shardBytes[0].length;
                }
            }
        } else {
            long present = java.util.Arrays.stream(shardBytes).filter(b -> b != null).count();
            if (present < rs.dataShards()) return new Result(0, 0, true);
            Set<Integer> haveIdx = new HashSet<>();
            good.forEach(r -> haveIdx.add(r.index()));
            List<String> candidates = placementCandidates(key, used, bad);
            String base = meta.shards().get(0).shardId().replaceAll("\\.s\\d+$", "");
            for (int idx = 0; idx < rs.totalShards() && !candidates.isEmpty(); idx++) {
                if (haveIdx.contains(idx)) continue;
                byte[] rebuilt = rs.reconstructShard(shardBytes, idx);
                String node = candidates.remove(0);
                String shardId = base + ".s" + idx;
                if (objects.putOrNull(node, shardId, rebuilt)) {
                    added.add(new ShardRef(idx, shardId, node, Hashing.sha256Hex(rebuilt)));
                    bytes += rebuilt.length;
                }
            }
        }

        // 3. Commit: keep good refs, add new ones, drop bad ones. Lose the race to an overwrite gracefully.
        List<ShardRef> next = new ArrayList<>(good);
        next.addAll(added);
        next.sort(java.util.Comparator.comparingInt(ShardRef::index));
        if (!metadata.replaceIfVersion(meta.withShards(next), meta.version())) {
            objects.deleteShardsQuietly(added);
            return Result.NONE;
        }
        // Delete corrupt copies on live nodes, unless the repair just rewrote that exact shard in place.
        Set<String> rewritten = new HashSet<>();
        added.forEach(r -> rewritten.add(r.nodeId() + "/" + r.shardId()));
        objects.deleteShardsQuietly(bad.stream().filter(r -> membership.isUp(r.nodeId()))
                .filter(r -> !rewritten.contains(r.nodeId() + "/" + r.shardId())).toList());
        totalShardsRebuilt.addAndGet(added.size());
        return new Result(added.size(), bytes, false);
    }

    /**
     * Live nodes to place rebuilt pieces on, in ring order. Nodes holding nothing of this object come
     * first; a live node whose copy was corrupt is a last resort (the shard is rewritten in place).
     */
    private List<String> placementCandidates(String key, Set<String> used, List<ShardRef> bad) {
        Set<String> badNodes = new HashSet<>();
        bad.forEach(r -> badNodes.add(r.nodeId()));
        int all = membership.ring().nodes().size();
        List<String> out = new ArrayList<>(membership.ring().nodesFor(key, all,
                n -> membership.isUp(n) && !used.contains(n) && !badNodes.contains(n)));
        out.addAll(membership.ring().nodesFor(key, all,
                n -> membership.isUp(n) && !used.contains(n) && badNodes.contains(n)));
        return out;
    }

    private void drainQueue() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                String key = queue.take();
                concurrency.acquire();
                try {
                    repair(key, true);
                } catch (RuntimeException ignored) {
                    // a failed repair is retried by the next read or scrub
                } finally {
                    concurrency.release();
                    pending.decrementAndGet();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Wait until queued read-repairs are done (tests and benchmarks). */
    public void awaitIdle(long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (pending.get() > 0) {
            if (System.currentTimeMillis() > deadline) return;
            Thread.sleep(10);
        }
    }

    @Override
    public void close() {
        queueWorker.interrupt();
        workers.shutdownNow();
    }
}

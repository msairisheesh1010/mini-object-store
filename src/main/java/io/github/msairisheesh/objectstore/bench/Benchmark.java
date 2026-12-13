package io.github.msairisheesh.objectstore.bench;

import io.github.msairisheesh.objectstore.cluster.LocalCluster;
import io.github.msairisheesh.objectstore.gateway.RepairService;
import io.github.msairisheesh.objectstore.meta.ObjectMeta;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.Scheme;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Measures the two storage schemes side by side on an 8-node local cluster:
 * write/read latency and throughput, storage overhead, reads with 2 nodes down,
 * and how long it takes to rebuild full redundancy.
 */
public final class Benchmark {
    private static final int CONCURRENCY = 16;
    private static final int NODES = 8; // after 2 failures, 6 live nodes are left for the 6 RS shards

    public static void run(int objects, int size) throws Exception {
        System.out.printf("%n%d objects x %d KiB, %d concurrent clients, %d nodes, RS(4,2) vs 3 replicas%n%n",
                objects, size / 1024, CONCURRENCY, NODES);
        System.out.println("| metric | replicated (3x) | erasure RS(4,2) |");
        System.out.println("|---|---|---|");
        Result r = runScheme(Scheme.REPLICATED, objects, size);
        Result e = runScheme(Scheme.ERASURE, objects, size);
        row("PUT p50 / p99 (ms)", r.put.p50() + " / " + r.put.p99(), e.put.p50() + " / " + e.put.p99());
        row("GET p50 / p99 (ms)", r.get.p50() + " / " + r.get.p99(), e.get.p50() + " / " + e.get.p99());
        row("PUT throughput (MiB/s)", fmt(r.putMiBs), fmt(e.putMiBs));
        row("GET throughput (MiB/s)", fmt(r.getMiBs), fmt(e.getMiBs));
        row("storage overhead", fmt(r.overhead) + "x", fmt(e.overhead) + "x");
        row("GET p50 / p99 with 2 nodes down (ms)", r.degraded.p50() + " / " + r.degraded.p99(),
                e.degraded.p50() + " / " + e.degraded.p99());
        row("failed reads with 2 nodes down", r.failedDegraded + " / " + objects, e.failedDegraded + " / " + objects);
        row("rebuild after 2 node failures", r.repair.millis() + " ms, " + r.repair.shardsRebuilt() + " shards, "
                + mib(r.repair.bytesWritten()) + " MiB written", e.repair.millis() + " ms, " + e.repair.shardsRebuilt()
                + " shards, " + mib(e.repair.bytesWritten()) + " MiB written");
        row("objects at full redundancy after rebuild", r.fullAfter + " / " + objects, e.fullAfter + " / " + objects);
        row("lost objects", String.valueOf(r.lost), String.valueOf(e.lost));
    }

    private record Latency(long p50, long p99) {
        static Latency of(long[] nanos) {
            long[] s = nanos.clone();
            Arrays.sort(s);
            return new Latency(s[s.length / 2] / 1_000_000, s[(int) Math.min(s.length - 1, s.length * 0.99)] / 1_000_000);
        }
    }

    private record Result(Latency put, Latency get, double putMiBs, double getMiBs, double overhead,
                          Latency degraded, int failedDegraded, RepairService.Report repair,
                          int fullAfter, int lost) {}

    private static Result runScheme(Scheme scheme, int n, int size) throws Exception {
        try (LocalCluster c = new LocalCluster(NODES, 4, 2)) {
            Random rnd = new Random(7);
            List<byte[]> payloads = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                byte[] b = new byte[size];
                rnd.nextBytes(b);
                payloads.add(b);
            }
            ExecutorService pool = Executors.newFixedThreadPool(CONCURRENCY);

            long[] putNs = new long[n];
            long t0 = System.nanoTime();
            parallel(pool, n, i -> {
                long s = System.nanoTime();
                c.objects.put("obj-" + i, payloads.get(i), scheme);
                putNs[i] = System.nanoTime() - s;
            });
            double putSecs = (System.nanoTime() - t0) / 1e9;
            double overhead = c.bytesOnDisk() / (double) ((long) n * size);

            long[] getNs = new long[n];
            t0 = System.nanoTime();
            parallel(pool, n, i -> {
                long s = System.nanoTime();
                byte[] got = c.objects.get("obj-" + i).orElseThrow();
                getNs[i] = System.nanoTime() - s;
                if (!Arrays.equals(got, payloads.get(i))) throw new IllegalStateException("data mismatch obj-" + i);
            });
            double getSecs = (System.nanoTime() - t0) / 1e9;

            // Two simultaneous node failures. Read repair is paused so the degraded-read numbers and the
            // rebuild timing each measure one thing (read repair has its own integration tests).
            c.repair.setReadRepairEnabled(false);
            c.kill("node-2");
            c.kill("node-5");
            long[] degNs = new long[n];
            AtomicInteger failed = new AtomicInteger();
            parallel(pool, n, i -> {
                long s = System.nanoTime();
                try {
                    if (!Arrays.equals(c.objects.get("obj-" + i).orElseThrow(), payloads.get(i))) failed.incrementAndGet();
                } catch (Exception ex) {
                    failed.incrementAndGet();
                }
                degNs[i] = System.nanoTime() - s;
            });
            RepairService.Report report = c.repair.repairAll(false);
            c.repair.setReadRepairEnabled(true);

            int full = 0;
            int target = scheme == Scheme.REPLICATED ? 3 : 6;
            for (ObjectMeta m : c.metadata.all()) {
                if (m.shards().size() == target && m.shards().stream().allMatch(s -> c.membership.isUp(s.nodeId()))) full++;
            }
            AtomicInteger lost = new AtomicInteger();
            parallel(pool, n, i -> {
                try {
                    if (!Arrays.equals(c.objects.get("obj-" + i).orElseThrow(), payloads.get(i))) lost.incrementAndGet();
                } catch (Exception ex) {
                    lost.incrementAndGet();
                }
            });
            pool.shutdown();
            double mib = (double) n * size / (1024 * 1024);
            return new Result(Latency.of(putNs), Latency.of(getNs), mib / putSecs, mib / getSecs, overhead,
                    Latency.of(degNs), failed.get(), report, full, lost.get());
        }
    }

    private interface Task { void run(int i) throws Exception; }

    private static void parallel(ExecutorService pool, int n, Task task) throws Exception {
        List<Future<?>> fs = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            int idx = i;
            fs.add(pool.submit(() -> { task.run(idx); return null; }));
        }
        for (Future<?> f : fs) f.get();
    }

    private static void row(String name, String a, String b) {
        System.out.printf("| %s | %s | %s |%n", name, a, b);
    }

    private static String mib(long bytes) {
        return String.format("%.0f", bytes / (1024.0 * 1024));
    }

    private static String fmt(double d) {
        return String.format("%.2f", d);
    }

    private Benchmark() {}
}

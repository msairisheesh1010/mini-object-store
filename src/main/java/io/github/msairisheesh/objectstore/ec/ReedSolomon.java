package io.github.msairisheesh.objectstore.ec;

import java.util.Arrays;

/**
 * Systematic Reed-Solomon erasure code over GF(2^8), written from scratch.
 *
 * <p>An object is split into {@code k} data shards and {@code m} parity shards. Any {@code k} of the
 * {@code k + m} shards are enough to rebuild the object, so up to {@code m} nodes can be lost.
 * With k=4, m=2 that costs 1.5x storage, versus 3x for keeping three full replicas, while still
 * surviving two failures.
 *
 * <p>The encoding matrix is the k x k identity stacked on an m x k Cauchy matrix. Every k x k
 * sub-matrix of that stack is invertible, which is exactly the property that guarantees
 * "any k shards are enough".
 */
public final class ReedSolomon {
    private static final byte[][] MUL = new byte[256][256];

    static {
        for (int a = 0; a < 256; a++)
            for (int b = 0; b < 256; b++) MUL[a][b] = (byte) GaloisField.mul(a, b);
    }

    private final int k;
    private final int m;
    private final int[][] matrix; // (k+m) x k

    public ReedSolomon(int dataShards, int parityShards) {
        if (dataShards < 1 || parityShards < 1 || dataShards + parityShards > 255)
            throw new IllegalArgumentException("need 1 <= k, 1 <= m, k + m <= 255");
        this.k = dataShards;
        this.m = parityShards;
        this.matrix = new int[k + m][k];
        for (int i = 0; i < k; i++) matrix[i][i] = 1;
        for (int i = 0; i < m; i++)
            for (int j = 0; j < k; j++)
                matrix[k + i][j] = GaloisField.inverse((k + i) ^ j); // Cauchy: 1 / (x_i + y_j), x_i != y_j
    }

    public int dataShards() { return k; }
    public int parityShards() { return m; }
    public int totalShards() { return k + m; }

    public int shardSize(int objectLength) {
        return Math.max(1, (objectLength + k - 1) / k);
    }

    /** Split {@code data} into k data shards (zero-padded) and compute m parity shards. */
    public byte[][] encode(byte[] data) {
        int size = shardSize(data.length);
        byte[][] shards = new byte[k + m][size];
        for (int i = 0; i < k; i++) {
            int from = i * size;
            if (from < data.length) System.arraycopy(data, from, shards[i], 0, Math.min(size, data.length - from));
        }
        for (int p = 0; p < m; p++) computeRow(matrix[k + p], shards, shards[k + p]);
        return shards;
    }

    /**
     * Rebuild the original object from any k shards.
     *
     * @param shards array of length k+m; missing or corrupt shards must be {@code null}
     * @param objectLength original length, to strip the padding
     */
    public byte[] decode(byte[][] shards, int objectLength) {
        byte[][] data = recoverDataShards(shards);
        int size = data[0].length;
        byte[] out = new byte[objectLength];
        for (int i = 0; i < k; i++) {
            int from = i * size;
            if (from >= objectLength) break;
            System.arraycopy(data[i], 0, out, from, Math.min(size, objectLength - from));
        }
        return out;
    }

    /** Rebuild one specific shard (data or parity) from any k others; used by the repair loop. */
    public byte[] reconstructShard(byte[][] shards, int index) {
        byte[][] data = recoverDataShards(shards);
        if (index < k) return data[index];
        byte[] out = new byte[data[0].length];
        computeRow(matrix[index], data, out);
        return out;
    }

    private byte[][] recoverDataShards(byte[][] shards) {
        if (shards.length != k + m) throw new IllegalArgumentException("expected " + (k + m) + " shard slots");
        int[] rows = new int[k];
        int found = 0;
        for (int i = 0; i < k + m && found < k; i++) if (shards[i] != null) rows[found++] = i;
        if (found < k) throw new IllegalStateException("only " + found + " shards available, need " + k);

        boolean allData = true;
        for (int i = 0; i < k; i++) allData &= rows[i] == i;
        if (allData) return Arrays.copyOf(shards, k);

        int[][] sub = new int[k][];
        byte[][] inputs = new byte[k][];
        for (int i = 0; i < k; i++) {
            sub[i] = matrix[rows[i]].clone();
            inputs[i] = shards[rows[i]];
        }
        int[][] inv = invert(sub);
        int size = inputs[0].length;
        byte[][] data = new byte[k][size];
        for (int i = 0; i < k; i++) computeRow(inv[i], inputs, data[i]);
        return data;
    }

    /** out = sum_j coeffs[j] * inputs[j], over GF(256), byte by byte. */
    private static void computeRow(int[] coeffs, byte[][] inputs, byte[] out) {
        Arrays.fill(out, (byte) 0);
        for (int j = 0; j < coeffs.length; j++) {
            int c = coeffs[j];
            if (c == 0) continue;
            byte[] row = MUL[c];
            byte[] in = inputs[j];
            for (int b = 0; b < out.length; b++) out[b] ^= row[in[b] & 0xFF];
        }
    }

    /** Gauss-Jordan inversion over GF(256). */
    static int[][] invert(int[][] a) {
        int n = a.length;
        int[][] aug = new int[n][2 * n];
        for (int i = 0; i < n; i++) {
            System.arraycopy(a[i], 0, aug[i], 0, n);
            aug[i][n + i] = 1;
        }
        for (int col = 0; col < n; col++) {
            int pivot = col;
            while (pivot < n && aug[pivot][col] == 0) pivot++;
            if (pivot == n) throw new IllegalStateException("matrix is singular");
            int[] tmp = aug[col]; aug[col] = aug[pivot]; aug[pivot] = tmp;
            int inv = GaloisField.inverse(aug[col][col]);
            for (int j = 0; j < 2 * n; j++) aug[col][j] = GaloisField.mul(aug[col][j], inv);
            for (int r = 0; r < n; r++) {
                if (r == col || aug[r][col] == 0) continue;
                int f = aug[r][col];
                for (int j = 0; j < 2 * n; j++) aug[r][j] ^= GaloisField.mul(f, aug[col][j]);
            }
        }
        int[][] out = new int[n][n];
        for (int i = 0; i < n; i++) System.arraycopy(aug[i], n, out[i], 0, n);
        return out;
    }
}

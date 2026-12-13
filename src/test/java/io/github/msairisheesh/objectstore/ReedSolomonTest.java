package io.github.msairisheesh.objectstore;

import io.github.msairisheesh.objectstore.ec.GaloisField;
import io.github.msairisheesh.objectstore.ec.ReedSolomon;
import org.junit.jupiter.api.Test;

import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ReedSolomonTest {
    private final ReedSolomon rs = new ReedSolomon(4, 2);

    private static byte[] random(int n, long seed) {
        byte[] b = new byte[n];
        new Random(seed).nextBytes(b);
        return b;
    }

    @Test
    void fieldArithmeticIsConsistent() {
        for (int a = 1; a < 256; a++) {
            assertEquals(1, GaloisField.mul(a, GaloisField.inverse(a)));
            for (int b = 1; b < 256; b += 17) assertEquals(a, GaloisField.div(GaloisField.mul(a, b), b));
        }
    }

    @Test
    void roundTripWithAllShards() {
        for (int len : new int[]{0, 1, 3, 4, 5, 1000, 65_537}) {
            byte[] data = random(len, len);
            assertArrayEquals(data, rs.decode(rs.encode(data), len), "length " + len);
        }
    }

    @Test
    void anyTwoLostShardsAreRecoverable() {
        byte[] data = random(10_007, 1);
        byte[][] full = rs.encode(data);
        int combos = 0;
        for (int a = 0; a < 6; a++) {
            for (int b = a; b < 6; b++) {
                byte[][] s = full.clone();
                s[a] = null;
                s[b] = null;
                assertArrayEquals(data, rs.decode(s, data.length), "lost shards " + a + "," + b);
                combos++;
            }
        }
        assertEquals(21, combos); // 6 single losses + 15 double losses
    }

    @Test
    void threeLostShardsFail() {
        byte[][] s = rs.encode(random(100, 2));
        s[0] = null;
        s[3] = null;
        s[5] = null;
        assertThrows(IllegalStateException.class, () -> rs.decode(s, 100));
    }

    @Test
    void reconstructsAnyIndividualShardExactly() {
        byte[][] full = rs.encode(random(4096, 3));
        for (int lost = 0; lost < 6; lost++) {
            byte[][] s = full.clone();
            s[lost] = null;
            s[(lost + 1) % 6] = null;
            assertArrayEquals(full[lost], rs.reconstructShard(s, lost), "shard " + lost);
        }
    }

    @Test
    void otherGeometriesWork() {
        ReedSolomon wide = new ReedSolomon(10, 4);
        byte[] data = random(50_000, 4);
        byte[][] s = wide.encode(data);
        s[0] = s[4] = s[9] = s[12] = null;
        assertArrayEquals(data, wide.decode(s, data.length));
    }
}

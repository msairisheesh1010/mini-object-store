package io.github.msairisheesh.objectstore.ec;

/**
 * Arithmetic in GF(2^8), the finite field Reed-Solomon works in.
 *
 * <p>Every byte is a field element. Addition is XOR. Multiplication uses log/exp tables built
 * from the generator 2 and the primitive polynomial x^8 + x^4 + x^3 + x^2 + 1 (0x11D), the same
 * polynomial used by many storage systems.
 */
public final class GaloisField {
    private static final int POLY = 0x11D;
    static final int[] EXP = new int[512];
    static final int[] LOG = new int[256];

    static {
        int x = 1;
        for (int i = 0; i < 255; i++) {
            EXP[i] = x;
            LOG[x] = i;
            x <<= 1;
            if ((x & 0x100) != 0) x ^= POLY;
        }
        for (int i = 255; i < 512; i++) EXP[i] = EXP[i - 255]; // so mul never needs a modulo
    }

    private GaloisField() {}

    public static int add(int a, int b) {
        return a ^ b;
    }

    public static int mul(int a, int b) {
        if (a == 0 || b == 0) return 0;
        return EXP[LOG[a] + LOG[b]];
    }

    public static int div(int a, int b) {
        if (b == 0) throw new ArithmeticException("divide by zero in GF(256)");
        if (a == 0) return 0;
        return EXP[LOG[a] + 255 - LOG[b]];
    }

    public static int inverse(int a) {
        return div(1, a);
    }
}

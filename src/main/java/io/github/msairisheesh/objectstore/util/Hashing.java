package io.github.msairisheesh.objectstore.util;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** Checksums and ring positions. SHA-256 is used for both so the hash is well spread and collision-safe. */
public final class Hashing {
    private Hashing() {}

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Hex SHA-256 of a byte array, used to detect corrupted shards (bit rot). */
    public static String sha256Hex(byte[] data) {
        return HexFormat.of().formatHex(sha256().digest(data));
    }

    /** 64-bit position on the consistent-hash ring. */
    public static long ringPosition(String key) {
        byte[] d = sha256().digest(key.getBytes(StandardCharsets.UTF_8));
        return ByteBuffer.wrap(d, 0, 8).getLong();
    }
}

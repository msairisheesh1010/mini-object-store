package io.github.msairisheesh.objectstore.meta;

import java.util.List;

/**
 * Everything the gateway needs to find and verify an object's bytes.
 *
 * @param key      user-visible object key
 * @param size     original length in bytes
 * @param sha256   checksum of the whole object, verified end to end on every read
 * @param scheme   how the bytes are protected
 * @param version  increases on every overwrite, so old shards can never be mistaken for new ones
 * @param shards   where each piece lives
 */
public record ObjectMeta(String key, long size, String sha256, Scheme scheme, long version, List<ShardRef> shards) {

    public enum Scheme { REPLICATED, ERASURE }

    /**
     * One stored piece. For REPLICATED objects every ref holds the full object (index = replica number);
     * for ERASURE objects index is the Reed-Solomon shard number (0..k-1 data, k..k+m-1 parity).
     */
    public record ShardRef(int index, String shardId, String nodeId, String sha256) {}

    public ObjectMeta withShards(List<ShardRef> newShards) {
        return new ObjectMeta(key, size, sha256, scheme, version, List.copyOf(newShards));
    }
}

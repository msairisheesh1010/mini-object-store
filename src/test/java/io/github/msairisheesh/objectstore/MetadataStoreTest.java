package io.github.msairisheesh.objectstore;

import io.github.msairisheesh.objectstore.meta.MetadataStore;
import io.github.msairisheesh.objectstore.meta.ObjectMeta;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.Scheme;
import io.github.msairisheesh.objectstore.meta.ObjectMeta.ShardRef;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetadataStoreTest {

    private static ObjectMeta meta(String key, long version) {
        return new ObjectMeta(key, 42, "abc123", Scheme.ERASURE, version,
                List.of(new ShardRef(0, "id.v1.s0", "node-1", "aa"), new ShardRef(4, "id.v1.s4", "node-5", "bb")));
    }

    @Test
    void stateSurvivesRestartViaWalReplay() throws Exception {
        Path wal = Files.createTempDirectory("wal").resolve("meta.wal");
        try (MetadataStore s = new MetadataStore(wal)) {
            s.put(meta("photos/cat.jpg", 1));
            s.put(meta("tabs\tand,commas:in key", 1));
            s.put(meta("photos/cat.jpg", 2));
            s.put(meta("tmp", 1));
            s.remove("tmp");
        }
        try (MetadataStore s = new MetadataStore(wal)) {
            assertEquals(2, s.size());
            assertEquals(2L, s.get("photos/cat.jpg").orElseThrow().version());
            assertEquals(meta("tabs\tand,commas:in key", 1), s.get("tabs\tand,commas:in key").orElseThrow());
            assertFalse(s.get("tmp").isPresent());
            assertEquals(5, s.replayedEntries());
        }
    }

    @Test
    void tornLastLineFromCrashIsSkipped() throws Exception {
        Path wal = Files.createTempDirectory("wal").resolve("meta.wal");
        try (MetadataStore s = new MetadataStore(wal)) {
            s.put(meta("a", 1));
        }
        Files.writeString(wal, "PUT\tYg\t42\tabc", StandardCharsets.UTF_8, StandardOpenOption.APPEND); // half a record
        try (MetadataStore s = new MetadataStore(wal)) {
            assertEquals(1, s.size());
            assertEquals(1, s.skippedCorruptEntries());
        }
    }

    @Test
    void compareAndSetRejectsStaleVersion() {
        MetadataStore s = new MetadataStore();
        s.put(meta("k", 3));
        assertFalse(s.replaceIfVersion(meta("k", 3).withShards(List.of()), 2));
        assertTrue(s.replaceIfVersion(meta("k", 3).withShards(List.of()), 3));
        assertEquals(0, s.get("k").orElseThrow().shards().size());
    }
}

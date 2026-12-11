package com.lochan.lsm;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LSMTreeTest {

    @TempDir Path dir;

    /** Tiny memtable so tests exercise flushes and compactions with little data. */
    LSMTree.Options small() { return LSMTree.Options.defaults().withMemtableBytes(8 * 1024); }

    @Test
    void skipListKeepsKeysSorted() {
        SkipList<Integer> s = new SkipList<>();
        Random r = new Random(1);
        TreeMap<String, Integer> model = new TreeMap<>();
        for (int i = 0; i < 5000; i++) {
            String k = "k" + r.nextInt(2000);
            assertEquals(model.put(k, i), s.put(k, i));
        }
        assertEquals(model.size(), s.size());
        List<String> keys = new ArrayList<>();
        s.forEach(e -> keys.add(e.getKey()));
        assertEquals(new ArrayList<>(model.keySet()), keys);
        assertEquals(model.ceilingKey("k1500"), s.iteratorFrom("k1500").next().getKey());
    }

    @Test
    void bloomFilterHasNoFalseNegativesAndAbout1PercentFalsePositives() {
        BloomFilter b = new BloomFilter(100_000, 10);
        for (int i = 0; i < 100_000; i++) b.add("present-" + i);
        for (int i = 0; i < 100_000; i++) assertTrue(b.mightContain("present-" + i));
        int fp = 0;
        for (int i = 0; i < 100_000; i++) if (b.mightContain("absent-" + i)) fp++;
        double rate = fp / 100_000.0;
        assertTrue(rate < 0.02, "false positive rate too high: " + rate);
        BloomFilter copy = BloomFilter.fromBytes(b.toBytes());
        assertTrue(copy.mightContain("present-123"));
    }

    @Test
    void putGetDeleteAcrossMemtableAndDisk() {
        try (LSMTree db = LSMTree.open(dir, small())) {
            db.put("user:1", "Asha");
            db.flush();                                          // now on disk
            db.put("user:1", "Asha K");                          // newer version in memory
            assertEquals("Asha K", db.get("user:1"));
            db.flush();
            db.delete("user:1");                                 // tombstone hides both older versions
            assertNull(db.get("user:1"));
            db.flush();
            assertNull(db.get("user:1"));
            assertNull(db.get("never-written"));
        }
    }

    @Test
    void rangeScanMergesAllSourcesNewestWins() {
        try (LSMTree db = LSMTree.open(dir, small())) {
            for (int i = 0; i < 100; i++) db.put(String.format("k%03d", i), "v1");
            db.flush();
            for (int i = 0; i < 100; i += 2) db.put(String.format("k%03d", i), "v2");
            db.flush();
            for (int i = 0; i < 100; i += 10) db.delete(String.format("k%03d", i));
            List<Map.Entry<String, String>> r = db.scan("k010", "k020", 100);
            assertEquals(List.of("k011", "k012", "k013", "k014", "k015", "k016", "k017", "k018", "k019"),
                    r.stream().map(Map.Entry::getKey).toList());
            assertEquals("v2", r.get(1).getValue());             // k012 was overwritten
            assertEquals("v1", r.get(0).getValue());
            assertEquals(3, db.scan(null, null, 3).size());      // limit works
        }
    }

    @Test
    void compactionMergesTablesAndDropsDeletedData() throws Exception {
        try (LSMTree db = LSMTree.open(dir, small())) {
            for (int round = 0; round < 12; round++) {
                for (int i = 0; i < 200; i++) db.put("key" + i, "round" + round);
                db.flush();
            }
            for (int i = 0; i < 200; i++) db.delete("key" + i);
            db.flush();
            db.awaitCompaction();
            LSMTree.Stats s = db.stats();
            assertTrue(s.compactions() > 0);
            assertTrue(s.tablesPerLevel().stream().allMatch(n -> n < 4), "levels not compacted: " + s.tablesPerLevel());
            for (int i = 0; i < 200; i++) assertNull(db.get("key" + i));
            long sstFiles;
            try (Stream<Path> f = Files.list(dir)) { sstFiles = f.filter(p -> p.toString().endsWith(".sst")).count(); }
            assertEquals(s.tablesPerLevel().stream().mapToInt(Integer::intValue).sum(), sstFiles, "old files not deleted");
        }
    }

    @Test
    void reopenAfterCleanClose() {
        try (LSMTree db = LSMTree.open(dir, small())) {
            for (int i = 0; i < 2000; i++) db.put("k" + i, "v" + i);
        }
        try (LSMTree db = LSMTree.open(dir, small())) {
            assertEquals("v1999", db.get("k1999"));
            assertEquals("v0", db.get("k0"));
        }
    }

    @Test
    void crashRecoveryReplaysTheWriteAheadLog() {
        LSMTree db = LSMTree.open(dir, LSMTree.Options.defaults());     // big memtable: nothing flushed
        for (int i = 0; i < 500; i++) db.put("k" + i, "v" + i);
        db.delete("k7");
        db.simulateCrash();                                              // memtable lost!
        try (LSMTree again = LSMTree.open(dir, LSMTree.Options.defaults())) {
            assertEquals("v499", again.get("k499"));
            assertNull(again.get("k7"));
        }
    }

    @Test
    void tornWalRecordIsIgnored() throws Exception {
        LSMTree db = LSMTree.open(dir, LSMTree.Options.defaults());
        db.put("a", "1");
        db.put("b", "2");
        db.simulateCrash();
        Path wal;
        try (Stream<Path> f = Files.list(dir)) { wal = f.filter(p -> p.getFileName().toString().startsWith("wal-")).findFirst().get(); }
        Files.write(wal, new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 9, 'x'}, StandardOpenOption.APPEND);   // half a record
        try (LSMTree again = LSMTree.open(dir, LSMTree.Options.defaults())) {
            assertEquals("1", again.get("a"));
            assertEquals("2", again.get("b"));
            again.put("c", "3");
            assertEquals("3", again.get("c"));
        }
    }

    /**
     * Property-based test: 30,000 random puts/deletes, mirrored into a TreeMap (the "model").
     * Along the way: flushes, background compactions, clean reopens and simulated crashes.
     * After every phase, the database must agree with the model exactly.
     */
    @Test
    void randomizedAgainstTreeMapModel() {
        Random r = new Random(42);
        TreeMap<String, String> model = new TreeMap<>();
        LSMTree db = LSMTree.open(dir, small());
        for (int phase = 0; phase < 10; phase++) {
            for (int i = 0; i < 3000; i++) {
                String k = "key" + r.nextInt(1500);
                if (r.nextInt(10) < 7) {
                    String v = "v" + r.nextInt(1_000_000);
                    db.put(k, v);
                    model.put(k, v);
                } else {
                    db.delete(k);
                    model.remove(k);
                }
            }
            switch (phase % 3) {
                case 0 -> { db.close(); db = LSMTree.open(dir, small()); }
                case 1 -> { db.simulateCrash(); db = LSMTree.open(dir, small()); }
                default -> db.awaitCompaction();
            }
            for (int k = 0; k < 1500; k++) assertEquals(model.get("key" + k), db.get("key" + k), "phase " + phase + " key" + k);
            List<Map.Entry<String, String>> all = db.scan(null, null, Integer.MAX_VALUE);
            assertEquals(new ArrayList<>(model.entrySet()), new ArrayList<>(all.stream()
                    .map(e -> Map.entry(e.getKey(), e.getValue())).toList()));
        }
        db.close();
    }
}

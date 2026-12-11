package com.lochan.lsm;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Random;
import java.util.stream.Stream;

/**
 * Benchmark: N random writes (16-byte keys, 100-byte values), then random reads of existing keys,
 * reads of keys that do NOT exist (with and without Bloom filters), and range scans.
 *   java -jar lsm-engine.jar [numKeys]        (default 1,000,000)
 */
public class Benchmark {

    public static void main(String[] args) throws IOException {
        int n = args.length > 0 ? Integer.parseInt(args[0]) : 1_000_000;
        System.out.printf("LSM benchmark: %,d keys, 16-byte keys, 100-byte values, 4 MB memtable, fanout 4%n%n", n);
        run(n, 10, true);
        run(n, 0, false);         // same engine, Bloom filters switched off, to show what they save
    }

    static void run(int n, int bloomBits, boolean full) throws IOException {
        Path dir = Files.createTempDirectory("lsm-bench");
        Random r = new Random(7);
        String value = "x".repeat(100);
        SSTable.BLOCK_READS.set(0);
        SSTable.BLOOM_SKIPS.set(0);
        try (LSMTree db = LSMTree.open(dir, LSMTree.Options.defaults().withBloomBitsPerKey(bloomBits))) {
            long t0 = System.nanoTime();
            for (int i = 0; i < n; i++) db.put(key(r.nextInt(n)), value);
            double writeSecs = (System.nanoTime() - t0) / 1e9;
            db.awaitCompaction();
            LSMTree.Stats s = db.stats();
            String label = bloomBits > 0 ? "Bloom filters ON (10 bits/key)" : "Bloom filters OFF";
            System.out.println("== " + label + ", " + String.format("%,d", n) + " keys ==");
            if (full) {
                System.out.printf("random writes : %,.0f ops/sec%n", n / writeSecs);
                System.out.printf("after load    : tables per level %s, %d flushes, %d compactions, %.1f MB on disk, write amplification %.1fx%n",
                        s.tablesPerLevel(), s.flushes(), s.compactions(), s.diskBytes() / 1e6, s.writeAmplification());
                int reads = 200_000;
                t0 = System.nanoTime();
                int found = 0;
                for (int i = 0; i < reads; i++) if (db.get(key(r.nextInt(n))) != null) found++;
                System.out.printf("random reads  : %,.0f ops/sec (existing-key range, %d%% hit)%n",
                        reads / ((System.nanoTime() - t0) / 1e9), 100 * found / reads);
                t0 = System.nanoTime();
                int scans = 2000;
                for (int i = 0; i < scans; i++) db.scan(key(r.nextInt(n)), null, 100);
                System.out.printf("range scans   : %,.0f scans/sec (100 keys each)%n", scans / ((System.nanoTime() - t0) / 1e9));
            }
            int misses = 200_000;
            long readsBefore = SSTable.BLOCK_READS.get();
            t0 = System.nanoTime();
            for (int i = 0; i < misses; i++) db.get(key(r.nextInt(n)) + "#");   // sorts BETWEEN real keys, so the index cannot rule it out
            double missSecs = (System.nanoTime() - t0) / 1e9;
            long blockReads = SSTable.BLOCK_READS.get() - readsBefore;
            System.out.printf("missing keys  : %,.0f lookups/sec, %.2f disk block reads per lookup%n%n",
                    misses / missSecs, (double) blockReads / misses);
        } finally {
            try (Stream<Path> files = Files.walk(dir)) {
                files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    static String key(int i) { return String.format("user%012d", i); }
}

package com.lochan.lsm;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

/**
 * A Log-Structured Merge (LSM) tree key-value storage engine, the design behind LevelDB,
 * RocksDB, Cassandra and HBase.
 *
 * <h2>The big idea</h2>
 * Disks (even SSDs) are much faster at writing big SEQUENTIAL chunks than at small random
 * updates. So an LSM tree never updates data in place:
 * <ol>
 *   <li><b>Write</b>: append to the write-ahead log (crash safety), then insert into the
 *       in-memory sorted MEMTABLE (a skip list). Very fast.</li>
 *   <li><b>Flush</b>: when the memtable is full (default 4 MB), write it out in one go as an
 *       immutable sorted file, an SSTable, into level 0.</li>
 *   <li><b>Read</b>: look in the memtable, then the SSTables from NEWEST to OLDEST. The first
 *       version found wins. Bloom filters skip files that can't contain the key.</li>
 *   <li><b>Compaction</b> (background thread): when a level holds {@code fanout} tables, merge
 *       them into one bigger table in the next level, throwing away overwritten values and
 *       deleted keys. This keeps reads fast and reclaims disk space.</li>
 * </ol>
 * This variant uses "size-tiered" compaction: level i+1 tables are about fanout times bigger than level i tables.
 *
 * <h2>Concurrency</h2>
 * One read-write lock: many readers in parallel; writers and the final "swap in the compacted
 * table" step are exclusive. The slow part of compaction (reading and merging files) runs
 * WITHOUT the lock, so reads and writes continue while it runs.
 */
public class LSMTree implements AutoCloseable {

    public record Options(long memtableBytes, int bloomBitsPerKey, int blockEntries, int fanout, boolean syncWal) {
        public static Options defaults() { return new Options(4L << 20, 10, 16, 4, false); }
        public Options withMemtableBytes(long b) { return new Options(b, bloomBitsPerKey, blockEntries, fanout, syncWal); }
        public Options withBloomBitsPerKey(int b) { return new Options(memtableBytes, b, blockEntries, fanout, syncWal); }
    }

    private final Path dir;
    private final Options opt;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private final ExecutorService compactor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "lsm-compaction");
        t.setDaemon(true);
        return t;
    });

    // ---- guarded by lock ----
    private SkipList<Value> memtable = new SkipList<>();
    private long memtableBytes = 0;
    private WriteAheadLog wal;
    private final List<List<SSTable>> levels = new ArrayList<>();   // levels.get(0) = newest; each level newest-first
    private long nextId = 1;
    private boolean compactionQueued = false;
    private boolean closed = false;

    // ---- statistics (for write amplification etc.) ----
    private long userBytes = 0, sstBytesWritten = 0, walBytesFlushed = 0, flushes = 0, compactions = 0;

    private LSMTree(Path dir, Options opt) {
        this.dir = dir;
        this.opt = opt;
    }

    // ================================================================= open / recovery
    public static LSMTree open(Path dir) { return open(dir, Options.defaults()); }

    public static LSMTree open(Path dir, Options opt) {
        LSMTree db = new LSMTree(dir, opt);
        try {
            Files.createDirectories(dir);
            db.recover();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return db;
    }

    /**
     * Crash recovery: (1) the MANIFEST says which SSTables are live and in which level;
     * (2) replaying the WAL files rebuilds the memtable that was lost from RAM.
     */
    private void recover() throws IOException {
        Path manifest = dir.resolve("MANIFEST");
        List<Long> live = new ArrayList<>();
        if (Files.exists(manifest)) {
            List<String> lines = Files.readAllLines(manifest, StandardCharsets.UTF_8);
            nextId = Long.parseLong(lines.get(0).trim());
            for (String line : lines.subList(1, lines.size())) {
                if (line.isBlank()) continue;
                String[] p = line.trim().split(" ");
                int level = Integer.parseInt(p[0]);
                long id = Long.parseLong(p[1]);
                ensureLevel(level);
                levels.get(level).add(SSTable.open(sstPath(id), id));    // manifest lists newest first
                live.add(id);
            }
        }
        // remove leftovers of a crash: tables not in the manifest, half-written temp files
        try (Stream<Path> files = Files.list(dir)) {
            for (Path f : files.toList()) {
                String name = f.getFileName().toString();
                if (name.endsWith(".tmp")) Files.deleteIfExists(f);
                if (name.startsWith("sst-") && name.endsWith(".sst")) {
                    long id = Long.parseLong(name.substring(4, name.length() - 4));
                    if (!live.contains(id)) Files.deleteIfExists(f);
                }
            }
        }
        // replay old WALs (oldest first) into a fresh memtable
        List<Path> wals;
        try (Stream<Path> files = Files.list(dir)) {
            wals = files.filter(f -> f.getFileName().toString().matches("wal-\\d+\\.log"))
                    .sorted((a, b) -> Long.compare(walId(a), walId(b))).toList();
        }
        long maxWal = 0;
        for (Path w : wals) {
            WriteAheadLog.replay(w, (k, v) -> putInMemtable(k, v == null ? Value.TOMBSTONE : new Value(v)));
            maxWal = Math.max(maxWal, walId(w));
        }
        nextId = Math.max(nextId, maxWal + 1);
        wal = new WriteAheadLog(walPath(nextId++), opt.syncWal());
        // re-log the recovered memtable into the new WAL, then the old WAL files can go
        for (Iterator<Map.Entry<String, Value>> it = memtable.iterator(); it.hasNext(); ) {
            Map.Entry<String, Value> e = it.next();
            wal.append(e.getKey(), e.getValue().data());
        }
        for (Path w : wals) Files.deleteIfExists(w);
        writeManifest();
        scheduleCompaction();
    }

    private static long walId(Path p) {
        String n = p.getFileName().toString();
        return Long.parseLong(n.substring(4, n.length() - 4));
    }

    // ================================================================= writes
    public void put(String key, String value) {
        if (value == null) throw new IllegalArgumentException("value must not be null (use delete)");
        write(key, new Value(value));
    }

    public void delete(String key) { write(key, Value.TOMBSTONE); }

    private void write(String key, Value v) {
        if (key == null || key.isEmpty()) throw new IllegalArgumentException("key must not be empty");
        lock.writeLock().lock();
        try {
            checkOpen();
            wal.append(key, v.data());                       // 1. durable first
            putInMemtable(key, v);                           // 2. then visible
            userBytes += key.length() + (v.data() == null ? 0 : v.data().length());
            if (memtableBytes >= opt.memtableBytes()) flushLocked();
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void putInMemtable(String key, Value v) {
        memtable.put(key, v);
        memtableBytes += key.length() * 2L + (v.data() == null ? 0 : v.data().length() * 2L) + 48;   // rough RAM cost
    }

    // ================================================================= reads
    /** Returns the value, or null if the key does not exist (or was deleted). */
    public String get(String key) {
        lock.readLock().lock();
        try {
            checkOpen();
            Value v = memtable.get(key);
            if (v != null) return v.data();                  // newest data first
            for (List<SSTable> level : levels) {
                for (SSTable t : level) {                     // newest -> oldest
                    v = t.get(key);
                    if (v != null) return v.data();         // a tombstone returns null: deleted
                }
            }
            return null;
        } finally {
            lock.readLock().unlock();
        }
    }

    /** All live keys in [fromInclusive, toExclusive), sorted, at most {@code limit} of them. */
    public List<Map.Entry<String, String>> scan(String fromInclusive, String toExclusive, int limit) {
        lock.readLock().lock();
        try {
            checkOpen();
            List<Iterator<Map.Entry<String, Value>>> sources = new ArrayList<>();
            sources.add(memtable.iteratorFrom(fromInclusive));
            for (List<SSTable> level : levels) for (SSTable t : level) sources.add(t.iteratorFrom(fromInclusive));
            MergingIterator it = new MergingIterator(sources, true);
            List<Map.Entry<String, String>> out = new ArrayList<>();
            while (it.hasNext() && out.size() < limit) {
                Map.Entry<String, Value> e = it.next();
                if (toExclusive != null && e.getKey().compareTo(toExclusive) >= 0) break;
                out.add(new AbstractMap.SimpleImmutableEntry<>(e.getKey(), e.getValue().data()));
            }
            return out;
        } finally {
            lock.readLock().unlock();
        }
    }

    // ================================================================= flush
    public void flush() {
        lock.writeLock().lock();
        try {
            checkOpen();
            flushLocked();
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void flushLocked() {
        if (memtable.size() == 0) return;
        long id = nextId++;
        SSTable t = SSTable.write(sstPath(id), id, memtable.iterator(), memtable.size(),
                opt.bloomBitsPerKey(), opt.blockEntries());
        ensureLevel(0);
        levels.get(0).add(0, t);
        sstBytesWritten += t.fileSize();
        flushes++;
        WriteAheadLog old = wal;
        wal = new WriteAheadLog(walPath(nextId++), opt.syncWal());
        writeManifest();                                     // the table is now officially live...
        walBytesFlushed += old.bytesWritten();
        old.close();
        try { Files.deleteIfExists(old.file()); } catch (IOException e) { throw new UncheckedIOException(e); }   // ...so its WAL can go
        memtable = new SkipList<>();
        memtableBytes = 0;
        scheduleCompaction();
    }

    // ================================================================= compaction
    private void scheduleCompaction() {
        if (compactionQueued || closed) return;
        compactionQueued = true;
        compactor.execute(this::compactUntilDone);
    }

    private void compactUntilDone() {
        while (true) {
            int level;
            List<SSTable> inputs;
            boolean nothingOlder;
            lock.readLock().lock();
            try {
                if (closed) { compactionQueued = false; return; }
                level = -1;
                for (int i = 0; i < levels.size(); i++) if (levels.get(i).size() >= opt.fanout()) { level = i; break; }
                if (level == -1) { compactionQueued = false; return; }
                inputs = new ArrayList<>(levels.get(level));
                nothingOlder = true;
                for (int i = level + 1; i < levels.size(); i++) if (!levels.get(i).isEmpty()) nothingOlder = false;
            } finally {
                lock.readLock().unlock();
            }
            compact(level, inputs, nothingOlder);
        }
    }

    /** Merge all {@code inputs} (one level, newest first) into ONE table at the front of the next level. */
    private void compact(int level, List<SSTable> inputs, boolean nothingOlder) {
        long id;
        lock.writeLock().lock();
        try { id = nextId++; } finally { lock.writeLock().unlock(); }

        // The slow part, done WITHOUT holding the lock (input files are immutable).
        // Tombstones can only be dropped if no older table could still hold the deleted key.
        List<Iterator<Map.Entry<String, Value>>> sources = new ArrayList<>();
        long expected = 0;
        for (SSTable t : inputs) { sources.add(t.iteratorFrom(null)); expected += t.entryCount(); }
        SSTable merged = SSTable.write(sstPath(id), id, new MergingIterator(sources, nothingOlder),
                (int) Math.min(Integer.MAX_VALUE, expected), opt.bloomBitsPerKey(), opt.blockEntries());

        lock.writeLock().lock();
        try {
            if (closed) { merged.close(); return; }
            levels.get(level).removeAll(inputs);
            ensureLevel(level + 1);
            levels.get(level + 1).add(0, merged);
            sstBytesWritten += merged.fileSize();
            compactions++;
            writeManifest();
            for (SSTable t : inputs) {                        // safe: no reader holds the lock right now
                t.close();
                try { Files.deleteIfExists(t.path()); } catch (IOException e) { throw new UncheckedIOException(e); }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** Block until background compaction has nothing left to do (used by tests and benchmarks). */
    public void awaitCompaction() {
        try {
            compactor.submit(() -> { }).get();
            while (true) {
                lock.readLock().lock();
                boolean busy;
                try { busy = compactionQueued; } finally { lock.readLock().unlock(); }
                if (!busy) return;
                Thread.sleep(5);
            }
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    // ================================================================= manifest
    /** Atomically replace MANIFEST: write a temp file, then rename over the old one. */
    private void writeManifest() {
        StringBuilder sb = new StringBuilder().append(nextId).append('\n');
        for (int i = 0; i < levels.size(); i++) for (SSTable t : levels.get(i)) sb.append(i).append(' ').append(t.id()).append('\n');
        try {
            Path tmp = dir.resolve("MANIFEST.tmp");
            Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8);
            Files.move(tmp, dir.resolve("MANIFEST"), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ================================================================= helpers
    private void ensureLevel(int level) { while (levels.size() <= level) levels.add(new ArrayList<>()); }
    private Path sstPath(long id) { return dir.resolve(String.format("sst-%06d.sst", id)); }
    private Path walPath(long id) { return dir.resolve(String.format("wal-%06d.log", id)); }
    private void checkOpen() { if (closed) throw new IllegalStateException("database is closed"); }

    public record Stats(List<Integer> tablesPerLevel, long flushes, long compactions, double writeAmplification,
                        long diskBytes, long blockReads, long bloomSkips) { }

    public Stats stats() {
        lock.readLock().lock();
        try {
            List<Integer> perLevel = levels.stream().map(List::size).toList();
            long disk = levels.stream().flatMap(List::stream).mapToLong(SSTable::fileSize).sum();
            double wa = userBytes == 0 ? 0 : (double) (sstBytesWritten + walBytesFlushed + wal.bytesWritten()) / userBytes;
            return new Stats(perLevel, flushes, compactions, wa, disk, SSTable.BLOCK_READS.get(), SSTable.BLOOM_SKIPS.get());
        } finally {
            lock.readLock().unlock();
        }
    }

    /** Clean shutdown: stop compaction, flush the memtable, close every file. */
    @Override
    public void close() {
        awaitCompaction();
        lock.writeLock().lock();
        try {
            if (closed) return;
            flushLocked();
            closed = true;
            compactor.shutdownNow();
            levels.forEach(l -> l.forEach(SSTable::close));
            wal.close();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /** For tests: die WITHOUT flushing, as if the power went out. The WAL must bring the data back. */
    public void simulateCrash() {
        lock.writeLock().lock();
        try {
            closed = true;
            compactor.shutdownNow();
            levels.forEach(l -> l.forEach(SSTable::close));
            wal.close();
        } finally {
            lock.writeLock().unlock();
        }
        try { compactor.awaitTermination(5, TimeUnit.SECONDS); } catch (InterruptedException ignored) { }
    }
}

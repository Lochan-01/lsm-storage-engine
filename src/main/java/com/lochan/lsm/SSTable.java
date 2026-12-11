package com.lochan.lsm;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * SSTable = "Sorted String Table": an IMMUTABLE file of key/value records sorted by key.
 *
 * <pre>
 * File layout:
 *   [data block 0][data block 1]...    records: keyLen | key | valueLen (-1 = tombstone) | value
 *   [sparse index]                     the FIRST key of every block + the block's file offset
 *   [bloom filter]
 *   [footer: indexOffset, bloomOffset, bloomLength, entryCount, MAGIC]   (40 bytes, at the very end)
 * </pre>
 *
 * Point lookup: (1) ask the Bloom filter, and if it says "no", stop with zero disk reads;
 * (2) binary-search the in-memory sparse index for the one block that could hold the key;
 * (3) read only that block (about 2 KB) and scan it. So at most ONE disk read per SSTable.
 */
public class SSTable implements AutoCloseable {

    static final long MAGIC = 0x4C534D5353544142L;      // "LSMSSTAB"
    static final int FOOTER = 40;

    private final Path path;
    private final long id;
    private final FileChannel ch;
    private final String[] indexKeys;
    private final long[] indexOffsets;
    private final long dataEnd;
    private final BloomFilter bloom;
    private final long entryCount;
    private final long fileSize;

    // statistics shared by all tables
    public static final AtomicLong BLOCK_READS = new AtomicLong();
    public static final AtomicLong BLOOM_SKIPS = new AtomicLong();

    // ================================================================= writing
    /**
     * Write a new SSTable from entries that are ALREADY SORTED by key. Writes to a temp file
     * and renames it at the end, so a crash never leaves a half-written table behind.
     */
    public static SSTable write(Path path, long id, Iterator<Map.Entry<String, Value>> sorted,
                                int expectedKeys, int bitsPerKey, int blockEntries) {
        Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
        BloomFilter bloom = bitsPerKey > 0 ? new BloomFilter(Math.max(1, expectedKeys), bitsPerKey) : null;
        List<String> idxKeys = new ArrayList<>();
        List<Long> idxOffsets = new ArrayList<>();
        try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(tmp), 1 << 16))) {
            long offset = 0, count = 0;
            String prev = null;
            while (sorted.hasNext()) {
                Map.Entry<String, Value> e = sorted.next();
                if (prev != null && e.getKey().compareTo(prev) <= 0) throw new IllegalArgumentException("keys not sorted: " + e.getKey());
                prev = e.getKey();
                if (count % blockEntries == 0) { idxKeys.add(e.getKey()); idxOffsets.add(offset); }
                byte[] k = e.getKey().getBytes(StandardCharsets.UTF_8);
                out.writeInt(k.length);
                out.write(k);
                offset += 4 + k.length;
                if (e.getValue().isTombstone()) {
                    out.writeInt(-1);
                    offset += 4;
                } else {
                    byte[] v = e.getValue().data().getBytes(StandardCharsets.UTF_8);
                    out.writeInt(v.length);
                    out.write(v);
                    offset += 4 + v.length;
                }
                if (bloom != null) bloom.add(e.getKey());
                count++;
            }
            long indexOffset = offset;
            out.writeInt(idxKeys.size());
            offset += 4;
            for (int i = 0; i < idxKeys.size(); i++) {
                byte[] k = idxKeys.get(i).getBytes(StandardCharsets.UTF_8);
                out.writeInt(k.length);
                out.write(k);
                out.writeLong(idxOffsets.get(i));
                offset += 4 + k.length + 8;
            }
            long bloomOffset = offset;
            byte[] bloomBytes = bloom == null ? new byte[0] : bloom.toBytes();
            out.write(bloomBytes);
            out.writeLong(indexOffset);
            out.writeLong(bloomOffset);
            out.writeLong(bloomBytes.length);
            out.writeLong(count);
            out.writeLong(MAGIC);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        try {
            try (FileChannel c = FileChannel.open(tmp, StandardOpenOption.WRITE)) { c.force(true); }
            Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return open(path, id);
    }

    // ================================================================= reading
    public static SSTable open(Path path, long id) {
        try {
            return new SSTable(path, id);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private SSTable(Path path, long id) throws IOException {
        this.path = path;
        this.id = id;
        this.ch = FileChannel.open(path, StandardOpenOption.READ);
        this.fileSize = ch.size();
        ByteBuffer footer = read(fileSize - FOOTER, FOOTER);
        long indexOffset = footer.getLong(), bloomOffset = footer.getLong(), bloomLen = footer.getLong();
        this.entryCount = footer.getLong();
        if (footer.getLong() != MAGIC) throw new IOException("not an SSTable (bad magic): " + path);
        this.dataEnd = indexOffset;

        ByteBuffer idx = read(indexOffset, (int) (bloomOffset - indexOffset));
        int n = idx.getInt();
        indexKeys = new String[n];
        indexOffsets = new long[n];
        for (int i = 0; i < n; i++) {
            byte[] k = new byte[idx.getInt()];
            idx.get(k);
            indexKeys[i] = new String(k, StandardCharsets.UTF_8);
            indexOffsets[i] = idx.getLong();
        }
        this.bloom = bloomLen > 0 ? BloomFilter.fromBytes(read(bloomOffset, (int) bloomLen).array()) : null;
    }

    private ByteBuffer read(long position, int length) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(length);
        while (buf.hasRemaining()) {
            if (ch.read(buf, position + buf.position()) < 0) throw new IOException("unexpected end of file " + path);
        }
        buf.flip();
        return buf;
    }

    /** Index of the last block whose first key is <= key (binary search), or -1. */
    private int blockFor(String key) {
        int lo = 0, hi = indexKeys.length - 1, ans = -1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            if (indexKeys[mid].compareTo(key) <= 0) { ans = mid; lo = mid + 1; } else hi = mid - 1;
        }
        return ans;
    }

    private List<Map.Entry<String, Value>> readBlock(int b) {
        long start = indexOffsets[b];
        long end = b + 1 < indexOffsets.length ? indexOffsets[b + 1] : dataEnd;
        BLOCK_READS.incrementAndGet();
        try {
            ByteBuffer buf = read(start, (int) (end - start));
            List<Map.Entry<String, Value>> out = new ArrayList<>();
            while (buf.hasRemaining()) {
                byte[] k = new byte[buf.getInt()];
                buf.get(k);
                int vLen = buf.getInt();
                Value v;
                if (vLen == -1) v = Value.TOMBSTONE;
                else { byte[] vb = new byte[vLen]; buf.get(vb); v = new Value(new String(vb, StandardCharsets.UTF_8)); }
                out.add(Map.entry(new String(k, StandardCharsets.UTF_8), v));
            }
            return out;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Returns the stored Value (possibly a tombstone), or null if this table has no record for key. */
    public Value get(String key) {
        if (indexKeys.length == 0) return null;
        if (bloom != null && !bloom.mightContain(key)) { BLOOM_SKIPS.incrementAndGet(); return null; }
        int b = blockFor(key);
        if (b < 0) return null;                               // smaller than the table's first key
        for (Map.Entry<String, Value> e : readBlock(b)) {
            int c = e.getKey().compareTo(key);
            if (c == 0) return e.getValue();
            if (c > 0) break;
        }
        return null;
    }

    /** Sorted iterator over all records with key >= fromKey (null = from the beginning). */
    public Iterator<Map.Entry<String, Value>> iteratorFrom(String fromKey) {
        int startBlock = fromKey == null ? 0 : Math.max(0, blockFor(fromKey));
        return new Iterator<>() {
            int block = startBlock;
            Iterator<Map.Entry<String, Value>> cur = null;
            Map.Entry<String, Value> nextEntry = advance();

            private Map.Entry<String, Value> advance() {
                while (true) {
                    if (cur != null && cur.hasNext()) {
                        Map.Entry<String, Value> e = cur.next();
                        if (fromKey == null || e.getKey().compareTo(fromKey) >= 0) return e;
                        continue;
                    }
                    if (block >= indexKeys.length) return null;
                    cur = readBlock(block++).iterator();
                }
            }
            public boolean hasNext() { return nextEntry != null; }
            public Map.Entry<String, Value> next() {
                if (nextEntry == null) throw new NoSuchElementException();
                Map.Entry<String, Value> e = nextEntry;
                nextEntry = advance();
                return e;
            }
        };
    }

    public long id() { return id; }
    public Path path() { return path; }
    public long entryCount() { return entryCount; }
    public long fileSize() { return fileSize; }

    @Override
    public void close() {
        try { ch.close(); } catch (IOException e) { throw new UncheckedIOException(e); }
    }
}

package com.lochan.lsm;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * A Bloom filter answers "is this key POSSIBLY in the file?" using very little memory.
 *   - "no"    -> the key is DEFINITELY not there: skip reading the file (saves a disk read)
 *   - "maybe" -> it might be there (with a small false-positive rate, ~1% at 10 bits per key)
 *
 * <p>How: a bit array plus k hash functions. Adding a key sets k bits; checking a key tests
 * those k bits. If any bit is 0, the key was never added. We derive k hashes from two base
 * hashes (h1 + i*h2, "double hashing"), which is as good as k independent hash functions.
 */
public class BloomFilter {

    private final long[] bits;
    private final int numBits;
    private final int numHashes;

    /** Size the filter for {@code expectedKeys} keys with {@code bitsPerKey} bits each (10 -> about 1% false positives). */
    public BloomFilter(int expectedKeys, int bitsPerKey) {
        this.numBits = Math.max(64, expectedKeys * bitsPerKey);
        this.bits = new long[(numBits + 63) / 64];
        this.numHashes = Math.max(1, Math.min(30, (int) Math.round(bitsPerKey * Math.log(2))));   // optimal k = (m/n) ln 2
    }

    private BloomFilter(long[] bits, int numBits, int numHashes) {
        this.bits = bits;
        this.numBits = numBits;
        this.numHashes = numHashes;
    }

    public void add(String key) {
        long h = hash64(key);
        int h1 = (int) h, h2 = (int) (h >>> 32);
        for (int i = 0; i < numHashes; i++) {
            int bit = Math.floorMod(h1 + i * h2, numBits);
            bits[bit >>> 6] |= 1L << (bit & 63);
        }
    }

    public boolean mightContain(String key) {
        long h = hash64(key);
        int h1 = (int) h, h2 = (int) (h >>> 32);
        for (int i = 0; i < numHashes; i++) {
            int bit = Math.floorMod(h1 + i * h2, numBits);
            if ((bits[bit >>> 6] & (1L << (bit & 63))) == 0) return false;
        }
        return true;
    }

    /** 64-bit FNV-1a hash followed by a MurmurHash3 finaliser for good bit mixing. */
    static long hash64(String key) {
        long h = 0xcbf29ce484222325L;
        for (byte b : key.getBytes(StandardCharsets.UTF_8)) {
            h ^= b;
            h *= 0x100000001b3L;
        }
        h ^= h >>> 33; h *= 0xff51afd7ed558ccdL;
        h ^= h >>> 33; h *= 0xc4ceb9fe1a85ec53L;
        h ^= h >>> 33;
        return h;
    }

    public byte[] toBytes() {
        ByteBuffer buf = ByteBuffer.allocate(8 + bits.length * 8);
        buf.putInt(numBits).putInt(numHashes);
        for (long w : bits) buf.putLong(w);
        return buf.array();
    }

    public static BloomFilter fromBytes(byte[] data) {
        ByteBuffer buf = ByteBuffer.wrap(data);
        int numBits = buf.getInt(), numHashes = buf.getInt();
        long[] bits = new long[(numBits + 63) / 64];
        for (int i = 0; i < bits.length; i++) bits[i] = buf.getLong();
        return new BloomFilter(bits, numBits, numHashes);
    }

    public int sizeBytes() { return bits.length * 8; }
}

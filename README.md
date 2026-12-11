# Project 2: LSM-Tree Storage Engine (Java 21)

A **database storage engine** built from scratch, using the **Log-Structured Merge tree** design
behind Google's **LevelDB/Bigtable**, Meta's **RocksDB**, **Cassandra**, **HBase** and **ScyllaDB**.
It stores key-value data on disk, survives crashes, and handles about 100,000 writes per second
on a laptop.

Everything is in plain Java 21: a custom skip list, Bloom filter, write-ahead log, on-disk file
format, k-way merge and background compaction. No libraries except JUnit for tests.

---

## 1. The problem, in easy words

Hard disks and SSDs are **fast at writing big sequential chunks** but **slow at many small
random updates**. A classic B-tree database (like MySQL's InnoDB) updates pages *in place*, which
means many random writes.

An LSM tree takes a different approach: **never update anything in place.**
New data is collected in memory and written out later in big, sorted, sequential batches. Old
files are merged in the background. This is why write-heavy systems (logs, messaging,
time-series, Instagram/Facebook feeds) use LSM trees.

---

## 2. The pieces (in the order data flows through them)

```
  put("user:42", "Asha")
        │
        ▼
 ┌───────────────┐   1. append to the log on disk (crash safety)
 │ Write-Ahead   │
 │ Log (WAL)     │
 └───────────────┘
        │
        ▼
 ┌───────────────┐   2. insert into the sorted in-memory table
 │  MemTable     │      (a skip list), so reads see it immediately
 │  (skip list)  │
 └───────────────┘
        │  when it reaches 4 MB
        ▼
 ┌───────────────┐   3. FLUSH: written once, sequentially, as an immutable sorted file
 │ Level 0       │      SSTable = data blocks + index + Bloom filter
 │ SSTables      │
 └───────────────┘
        │  when a level has 4 tables
        ▼
 ┌───────────────┐   4. COMPACTION (background thread): merge 4 tables into 1 bigger one
 │ Level 1, 2, 3 │      in the next level, dropping overwritten values and deleted keys
 └───────────────┘
```

### 2.1 Write-Ahead Log: `WriteAheadLog.java`
Memory is lost when the program crashes, so **before** a write goes into memory it is appended
to a log file. Each record is `[CRC checksum][key length][key][value length][value]`.
After a crash, we **replay** the log to rebuild the memtable. If the crash happened in the middle
of writing a record (a "torn write"), the checksum doesn't match and we stop there, keeping
everything before it.

### 2.2 MemTable as a Skip List: `SkipList.java`
A sorted structure in memory. A skip list is a linked list with "express lanes": each node is
randomly promoted to higher levels (like a coin flip), so a search can skip over large parts of the
list, which gives **O(log n)** search and insert on average. Redis also uses skip lists for sorted sets.
I chose it over a balanced tree because it is simple and it supports "iterate from key X onwards",
which range scans need.

### 2.3 SSTable (Sorted String Table): `SSTable.java`
The immutable on-disk file. Layout:
```
 [ data block 1 ][ data block 2 ] ... [ sparse index ][ Bloom filter ][ footer: 40 bytes ]
```
- **Data blocks**: 16 sorted key-value entries each.
- **Sparse index**: the first key of every block and where the block starts. It is small, so it stays in memory.
  To find a key: binary search the index → read **one** block from disk → search inside it.
- **Bloom filter** (see below).
- **Footer**: where the index and filter start, plus a "magic number" to detect corrupt files.
- Written to a temp file and then **atomically renamed**, so a crash never leaves a half-written table.

### 2.4 Bloom Filter: `BloomFilter.java`
A tiny bit array that answers **"is this key DEFINITELY NOT in the file?"** Each key sets
k = 7 bits chosen by hash functions. When looking a key up, if any of its 7 bits is 0, the key is
certainly absent and we **skip the file without touching the disk**.
It can give false positives ("maybe there") but never false negatives. With 10 bits per key the
false-positive rate is about 1%, and the unit test checks that it stays under 2%.

### 2.5 Reads: `LSMTree.get`
Check the memtable, then SSTables **from newest to oldest**. The first version found is the
answer, because newer data always wins.
**Deletes** write a special marker called a **tombstone**. If the newest version is a tombstone,
the key is deleted, even if older files still have the old value.

### 2.6 Compaction: `MergingIterator.java` + `LSMTree.compact`
Without it, files pile up and every read checks more of them. Compaction merges the 4 tables
of a level into one bigger table in the next level (**size-tiered**: each level's tables are about 4
times bigger than the previous one's).
- **K-way merge** with a min-heap: all input files are already sorted, so we stream through them
  together and write the merged output in one pass. RAM stays small no matter how big the files are.
- When the same key appears in several files, **the newest wins**; older versions are thrown away.
- Tombstones are dropped only when no older level could still hold that key. Dropping one too early
  would bring deleted data back to life (a classic bug).
- The slow merge runs **without holding the lock**, so reads and writes continue. Only the final
  "swap in the new file" step takes the write lock for a moment.

### 2.7 MANIFEST and recovery
The `MANIFEST` file lists which SSTables are live and at which level. It is rewritten
atomically (temp file + rename) after every flush and compaction. On startup:
1. read the MANIFEST and open those tables,
2. delete leftover files from a crash (tables not in the manifest, `.tmp` files),
3. replay the WAL to restore the data that was only in memory.

### 2.8 Concurrency
One `ReentrantReadWriteLock`: **many readers at the same time**; a writer gets exclusive access. One
background thread does compaction.

---

## 3. Code map

`src/main/java/com/lochan/lsm/`

| File | What it does |
|---|---|
| `LSMTree.java` | **The engine**: put / get / delete / scan, flush, compaction scheduling, MANIFEST, recovery, stats |
| `SkipList.java` | In-memory sorted map (the memtable) |
| `WriteAheadLog.java` | Crash-safe append-only log with checksums and torn-write detection |
| `SSTable.java` | Writing and reading the on-disk sorted file format |
| `BloomFilter.java` | Probabilistic "definitely not here" filter (double hashing) |
| `MergingIterator.java` | Heap-based k-way merge, newest version wins |
| `Value.java` | A value or a TOMBSTONE (delete marker) |
| `Benchmark.java` | 1-million-key performance test |

---

## 4. Tests (9 of 9 passing)

`src/test/java/com/lochan/lsm/LSMTreeTest.java`

1. Skip list keeps keys sorted (compared against Java's `TreeMap`)
2. Bloom filter: **zero** false negatives over 100,000 keys, false-positive rate under 2%
3. put / get / delete across memory and disk (a tombstone hides older versions)
4. Range scan merges all sources, newest wins, respects the limit
5. Compaction merges tables, drops deleted data, and deletes the old files
6. Reopen after a clean shutdown
7. **Crash recovery**: data that was only in memory comes back from the WAL
8. **Torn WAL record** (half-written at crash time) is safely ignored
9. **Randomized model test**: 30,000 random puts and deletes, with clean restarts, *simulated crashes*
   and background compactions in between, mirrored into a `TreeMap`. After every phase the
   database must match the TreeMap **exactly**, for every key and for full scans.

---

## 5. Results (measured on my laptop: 4-core Windows 11, Java 21, SSD)

1,000,000 random writes (16-byte keys, 100-byte values), 4 MB memtable, fanout 4:

| Measurement | Result |
|---|---|
| Random writes | **~105,000 writes/sec** |
| Random reads | **~120,000 reads/sec** |
| Range scans (100 keys each) | ~8,700 scans/sec |
| Flushes / compactions during the load | 66 / 21 |
| Write amplification (bytes written to disk ÷ bytes the user wrote) | **4.8×** |
| Lookups of keys that do **not** exist, Bloom filters **ON** | **~580,000/sec**, 0.02 disk block reads per lookup |
| Same, Bloom filters **OFF** | ~41,000/sec, 3.00 block reads per lookup |

**The Bloom filter makes "key not found" about 14× faster** and cuts disk reads by over 99%.

*Write amplification* is the price LSM trees pay: compaction rewrites data several times. The
trade-off between size-tiered compaction (lower write amp, used here) and leveled compaction
(lower read and space amp, used by LevelDB) is a classic system-design discussion.

Numbers depend on the machine; run the benchmark to get yours.

---

## 6. How to run it

Needs **Java 21**. No Maven or Gradle needed.

```bash
bash build.sh            # compile + run the 9 tests + build lsm-engine.jar   (Windows: build.bat)
java -jar lsm-engine.jar            # the 1M-key benchmark (~1 minute)
java -jar lsm-engine.jar 200000     # smaller run
```

Using it from code:
```java
try (LSMTree db = LSMTree.open(Path.of("mydb"))) {
    db.put("user:1", "Asha");
    db.get("user:1");                       // "Asha"
    db.delete("user:1");
    db.scan("user:", "user;", 100);         // all keys starting with "user:"
}
```

---

## 7. What to say in an interview

- **"LSM vs B-tree?"** LSM: faster writes (sequential I/O), better compression, but reads may check
  several files (fixed with Bloom filters and compaction) and compaction costs write amplification.
  B-tree: faster, more predictable reads; slower random writes.
- **"How do you make it crash-safe?"** WAL before memory, checksums to detect torn writes, immutable
  files written to temp and then atomically renamed, and a MANIFEST that is the single source of truth.
- **"How do you know it's correct?"** A randomized test checks the engine against a trusted model
  (`TreeMap`), with crashes injected. This is property-based testing, the same idea as Jepsen-style checks.
- **Honest limits:** single process; one global lock (RocksDB uses finer-grained locking);
  size-tiered only (no leveled compaction); no block cache or compression yet.

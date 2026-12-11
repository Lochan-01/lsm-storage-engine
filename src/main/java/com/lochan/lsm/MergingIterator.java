package com.lochan.lsm;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;

/**
 * K-way merge of several SORTED iterators into one sorted stream, using a min-heap.
 *
 * <p>Sources are given NEWEST FIRST. When the same key appears in several sources, only the
 * newest version is returned and the older ones are skipped. This one class powers both range
 * scans (memtable + all SSTables) and compaction (merging many SSTables into one).
 * Cost: O(total entries x log k) for k sources.
 */
public class MergingIterator implements Iterator<Map.Entry<String, Value>> {

    private record Head(Map.Entry<String, Value> entry, int rank, Iterator<Map.Entry<String, Value>> it) { }

    private final PriorityQueue<Head> heap = new PriorityQueue<>((a, b) -> {
        int c = a.entry().getKey().compareTo(b.entry().getKey());
        return c != 0 ? c : Integer.compare(a.rank(), b.rank());    // same key: newest (lowest rank) first
    });
    private final boolean dropTombstones;
    private Map.Entry<String, Value> next;

    public MergingIterator(List<Iterator<Map.Entry<String, Value>>> newestFirst, boolean dropTombstones) {
        this.dropTombstones = dropTombstones;
        for (int i = 0; i < newestFirst.size(); i++) {
            Iterator<Map.Entry<String, Value>> it = newestFirst.get(i);
            if (it.hasNext()) heap.add(new Head(it.next(), i, it));
        }
        next = advance();
    }

    private Map.Entry<String, Value> advance() {
        while (!heap.isEmpty()) {
            Head top = heap.poll();
            String key = top.entry().getKey();
            refill(top);
            while (!heap.isEmpty() && heap.peek().entry().getKey().equals(key)) refill(heap.poll());   // older versions: skip
            if (dropTombstones && top.entry().getValue().isTombstone()) continue;
            return top.entry();
        }
        return null;
    }

    private void refill(Head h) {
        if (h.it().hasNext()) heap.add(new Head(h.it().next(), h.rank(), h.it()));
    }

    @Override public boolean hasNext() { return next != null; }

    @Override public Map.Entry<String, Value> next() {
        if (next == null) throw new NoSuchElementException();
        Map.Entry<String, Value> e = next;
        next = advance();
        return e;
    }
}

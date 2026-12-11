package com.lochan.lsm;

import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.ThreadLocalRandom;

/**
 * A skip list: a sorted map with O(log n) average insert and search, built from linked lists.
 *
 * <p>Level 0 is an ordinary sorted linked list of every key. Each node is also promoted to
 * level 1 with probability 1/2, to level 2 with probability 1/4, and so on. A search starts at
 * the top level (few nodes, big jumps) and drops down a level whenever the next node would
 * overshoot, like taking an express train and then a local one. LevelDB and RocksDB use a skip
 * list for their in-memory table because it is simple and keeps keys sorted for flushing.
 *
 * <p>Not thread-safe by itself: {@link LSMTree} protects it with a read-write lock.
 */
public class SkipList<V> implements Iterable<Map.Entry<String, V>> {

    static final int MAX_LEVEL = 24;

    private static final class Node<V> {
        final String key;
        V value;
        @SuppressWarnings("unchecked")
        final Node<V>[] next = new Node[MAX_LEVEL];
        Node(String key, V value) { this.key = key; this.value = value; }
    }

    private final Node<V> head = new Node<>(null, null);
    private int level = 1;          // levels currently in use
    private int size = 0;

    private static int randomLevel() {
        int lvl = 1;
        while (lvl < MAX_LEVEL && ThreadLocalRandom.current().nextBoolean()) lvl++;   // coin flips
        return lvl;
    }

    /** Insert or replace. Returns the previous value (or null). */
    public V put(String key, V value) {
        @SuppressWarnings("unchecked")
        Node<V>[] update = new Node[MAX_LEVEL];      // the last node before `key` on each level
        Node<V> x = head;
        for (int i = level - 1; i >= 0; i--) {
            while (x.next[i] != null && x.next[i].key.compareTo(key) < 0) x = x.next[i];
            update[i] = x;
        }
        Node<V> found = x.next[0];
        if (found != null && found.key.equals(key)) {
            V old = found.value;
            found.value = value;
            return old;
        }
        int lvl = randomLevel();
        if (lvl > level) {
            for (int i = level; i < lvl; i++) update[i] = head;
            level = lvl;
        }
        Node<V> n = new Node<>(key, value);
        for (int i = 0; i < lvl; i++) {               // splice the node into each of its levels
            n.next[i] = update[i].next[i];
            update[i].next[i] = n;
        }
        size++;
        return null;
    }

    public V get(String key) {
        Node<V> n = findGreaterOrEqual(key);
        return n != null && n.key.equals(key) ? n.value : null;
    }

    public boolean containsKey(String key) {
        Node<V> n = findGreaterOrEqual(key);
        return n != null && n.key.equals(key);
    }

    private Node<V> findGreaterOrEqual(String key) {
        Node<V> x = head;
        for (int i = level - 1; i >= 0; i--) {
            while (x.next[i] != null && x.next[i].key.compareTo(key) < 0) x = x.next[i];
        }
        return x.next[0];
    }

    public int size() { return size; }

    /** All entries in key order, starting at the first key >= fromKey (null = from the start). */
    public Iterator<Map.Entry<String, V>> iteratorFrom(String fromKey) {
        Node<V> start = fromKey == null ? head.next[0] : findGreaterOrEqual(fromKey);
        return new Iterator<>() {
            Node<V> cur = start;
            public boolean hasNext() { return cur != null; }
            public Map.Entry<String, V> next() {
                if (cur == null) throw new NoSuchElementException();
                Map.Entry<String, V> e = Map.entry(cur.key, cur.value);
                cur = cur.next[0];
                return e;
            }
        };
    }

    @Override
    public Iterator<Map.Entry<String, V>> iterator() { return iteratorFrom(null); }
}

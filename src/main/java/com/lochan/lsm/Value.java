package com.lochan.lsm;

/**
 * A stored value. {@code data == null} is a TOMBSTONE: a marker meaning "this key was deleted".
 * In an LSM tree we never edit old files, so a delete must be written as a new record that
 * hides older versions of the key until compaction removes them for good.
 */
public record Value(String data) {
    public static final Value TOMBSTONE = new Value(null);
    public boolean isTombstone() { return data == null; }
}

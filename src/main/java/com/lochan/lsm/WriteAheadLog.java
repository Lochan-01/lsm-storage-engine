package com.lochan.lsm;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.function.BiConsumer;
import java.util.zip.CRC32;

/**
 * Write-Ahead Log (WAL): crash safety for the in-memory table.
 *
 * <p>Every write is appended here BEFORE it goes into the memtable. If the process crashes,
 * the memtable is gone, but replaying this file rebuilds it. Once the memtable has been flushed
 * to an SSTable, its WAL file is no longer needed and is deleted.
 *
 * <p>Record = [crc32 of the rest][keyLen][key][valueLen or -1 for a delete][value]. A record with
 * a wrong checksum or cut short (crash while writing) marks the end of valid data.
 */
public class WriteAheadLog implements AutoCloseable {

    private final Path file;
    private final FileChannel channel;
    private final boolean sync;
    private long bytesWritten = 0;

    public WriteAheadLog(Path file, boolean sync) {
        this.file = file;
        this.sync = sync;
        try {
            this.channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** value == null means "delete". */
    public void append(String key, String value) {
        byte[] k = key.getBytes(StandardCharsets.UTF_8);
        byte[] v = value == null ? null : value.getBytes(StandardCharsets.UTF_8);
        ByteBuffer body = ByteBuffer.allocate(4 + k.length + 4 + (v == null ? 0 : v.length));
        body.putInt(k.length).put(k).putInt(v == null ? -1 : v.length);
        if (v != null) body.put(v);
        CRC32 crc = new CRC32();
        crc.update(body.array());
        ByteBuffer rec = ByteBuffer.allocate(8 + body.capacity());
        rec.putLong(crc.getValue()).put(body.array()).flip();
        try {
            while (rec.hasRemaining()) channel.write(rec);
            if (sync) channel.force(false);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        bytesWritten += 8 + body.capacity();
    }

    public long bytesWritten() { return bytesWritten; }

    /** Replay every valid record in order. Returns the number of records replayed. */
    public static int replay(Path file, BiConsumer<String, String> apply) {
        if (!Files.exists(file)) return 0;
        int n = 0;
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file)))) {
            while (true) {
                long crc;
                byte[] k, v;
                try {
                    crc = in.readLong();
                    int kLen = in.readInt();
                    if (kLen < 0 || kLen > 1 << 20) break;
                    k = new byte[kLen];
                    in.readFully(k);
                    int vLen = in.readInt();
                    if (vLen < -1 || vLen > 1 << 26) break;
                    v = vLen == -1 ? null : new byte[vLen];
                    if (v != null) in.readFully(v);
                } catch (EOFException torn) {
                    break;                                  // crash in the middle of a write
                }
                ByteBuffer body = ByteBuffer.allocate(4 + k.length + 4 + (v == null ? 0 : v.length));
                body.putInt(k.length).put(k).putInt(v == null ? -1 : v.length);
                if (v != null) body.put(v);
                CRC32 c = new CRC32();
                c.update(body.array());
                if (c.getValue() != crc) break;             // corrupted record
                apply.accept(new String(k, StandardCharsets.UTF_8), v == null ? null : new String(v, StandardCharsets.UTF_8));
                n++;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return n;
    }

    public Path file() { return file; }

    @Override
    public void close() {
        try { channel.close(); } catch (IOException e) { throw new UncheckedIOException(e); }
    }
}

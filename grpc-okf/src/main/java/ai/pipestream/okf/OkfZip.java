package ai.pipestream.okf;

import java.io.BufferedOutputStream;
import java.io.Closeable;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.zip.CRC32;
import java.util.zip.Deflater;
import java.util.zip.DeflaterOutputStream;

/**
 * Writes a zip archive (OKF §3 distribution form) to a stream, one file
 * after the other. The directory of the archive is kept in a temporary file
 * until {@link #finish()}, so memory does not grow with the number of files.
 * Files, offsets and counts past the 32-bit and 16-bit limits of the format
 * use its Zip64 fields.
 */
public final class OkfZip implements Closeable {

    private static final int LOCAL_HEADER = 0x04034b50;
    private static final int DATA_DESCRIPTOR = 0x08074b50;
    private static final int CENTRAL_HEADER = 0x02014b50;
    private static final int END = 0x06054b50;
    private static final int ZIP64_END = 0x06064b50;
    private static final int ZIP64_LOCATOR = 0x07064b50;
    private static final short ZIP64_FIELD = 1;
    private static final short DEFLATE = 20;
    private static final short ZIP64 = 45;
    /** Sizes follow the data; the name is UTF-8. */
    private static final short FLAGS = (short) (1 << 3 | 1 << 11);
    private static final long MAX_INT = 0xFFFF_FFFFL;
    private static final int MAX_SHORT = 0xFFFF;
    /** From this size on a file might deflate to more than {@link #MAX_INT} bytes. */
    private static final long ZIP64_SIZE = 0xFF00_0000L;

    private final CountingOutputStream out;
    private final Deflater deflater;
    private final FileChannel directoryFile;
    private final OutputStream directory;
    private final short time;
    private final short date;
    private long files;

    /**
     * Starts an archive.
     *
     * @param out where it goes; not closed
     * @param at modification time of its files, written in UTC
     * @throws IOException when the temporary file cannot be created
     */
    public OkfZip(OutputStream out, Instant at) throws IOException {
        this(out, at, Deflater.DEFAULT_COMPRESSION);
    }

    /**
     * Starts an archive.
     *
     * @param out where it goes; not closed
     * @param at modification time of its files, written in UTC
     * @param level deflate level
     * @throws IOException when the temporary file cannot be created
     */
    OkfZip(OutputStream out, Instant at, int level) throws IOException {
        LocalDateTime modified = LocalDateTime.ofInstant(at, ZoneOffset.UTC);
        this.time = (short) (modified.getHour() << 11 | modified.getMinute() << 5 | modified.getSecond() / 2);
        this.date = (short) (Math.clamp(modified.getYear() - 1980, 0, 127) << 9 | modified.getMonthValue() << 5
                | modified.getDayOfMonth());
        this.out = new CountingOutputStream(out);
        Path spool = Files.createTempFile("okf-zip-", ".directory");
        this.directoryFile = FileChannel.open(spool, StandardOpenOption.READ, StandardOpenOption.WRITE,
                StandardOpenOption.DELETE_ON_CLOSE);
        this.directory = new BufferedOutputStream(Channels.newOutputStream(directoryFile), 64 * 1024);
        this.deflater = new Deflater(level, true);
    }

    /**
     * Adds a file.
     *
     * @param path its path in the archive, not added before
     * @param content its bytes
     * @throws IOException when they cannot be read or written
     * @throws IllegalArgumentException when the path is longer than the format allows
     */
    public void add(String path, MeasuredContent content) throws IOException {
        byte[] name = path.getBytes(StandardCharsets.UTF_8);
        if (name.length > MAX_SHORT) {
            throw new IllegalArgumentException("a zip holds no path of " + name.length + " bytes");
        }
        long offset = out.count();
        boolean large = content.size() >= ZIP64_SIZE;
        localHeader(name, large);
        long dataStart = out.count();
        CRC32 crc = new CRC32();
        deflater.reset();
        DeflaterOutputStream deflated = new DeflaterOutputStream(out, deflater, 8192);
        content.writeTo(new FilterOutputStream(deflated) {
            @Override
            public void write(int b) throws IOException {
                deflated.write(b);
                crc.update(b);
            }

            @Override
            public void write(byte[] bytes, int from, int length) throws IOException {
                deflated.write(bytes, from, length);
                crc.update(bytes, from, length);
            }
        });
        deflated.finish();
        long compressed = out.count() - dataStart;
        ByteBuffer descriptor = buffer(24).putInt(DATA_DESCRIPTOR).putInt((int) crc.getValue());
        if (large) {
            descriptor.putLong(compressed).putLong(content.size());
        } else {
            descriptor.putInt((int) compressed).putInt((int) content.size());
        }
        write(out, descriptor);
        centralHeader(name, crc.getValue(), compressed, content.size(), offset);
        files++;
    }

    private void localHeader(byte[] name, boolean large) throws IOException {
        ByteBuffer header = buffer(50).putInt(LOCAL_HEADER).putShort(large ? ZIP64 : DEFLATE).putShort(FLAGS)
                .putShort((short) Deflater.DEFLATED).putShort(time).putShort(date).putInt(0)
                .putInt(large ? (int) MAX_INT : 0).putInt(large ? (int) MAX_INT : 0)
                .putShort((short) name.length).putShort((short) (large ? 20 : 0));
        write(out, header);
        out.write(name);
        if (large) {
            write(out, buffer(20).putShort(ZIP64_FIELD).putShort((short) 16).putLong(0).putLong(0));
        }
    }

    private void centralHeader(byte[] name, long crc, long compressed, long size, long offset) throws IOException {
        ByteBuffer zip64 = buffer(28).putShort(ZIP64_FIELD).putShort((short) 0);
        for (long value : new long[] {size, compressed, offset}) {
            if (value >= MAX_INT) {
                zip64.putLong(value);
            }
        }
        zip64.putShort(2, (short) (zip64.position() - 4));
        boolean large = zip64.position() > 4;
        ByteBuffer header = buffer(46).putInt(CENTRAL_HEADER).putShort(ZIP64).putShort(large ? ZIP64 : DEFLATE)
                .putShort(FLAGS).putShort((short) Deflater.DEFLATED).putShort(time).putShort(date).putInt((int) crc)
                .putInt(field(compressed)).putInt(field(size)).putShort((short) name.length)
                .putShort((short) (large ? zip64.position() : 0)).putShort((short) 0).putShort((short) 0)
                .putShort((short) 0).putInt(0).putInt(field(offset));
        write(directory, header);
        directory.write(name);
        if (large) {
            write(directory, zip64);
        }
    }

    /**
     * Writes the directory of the archive, which ends it.
     *
     * @throws IOException when it cannot be written
     */
    public void finish() throws IOException {
        long offset = out.count();
        directory.flush();
        directoryFile.position(0);
        Channels.newInputStream(directoryFile).transferTo(out);
        long size = out.count() - offset;
        if (files >= MAX_SHORT || size >= MAX_INT || offset >= MAX_INT) {
            long zip64End = out.count();
            write(out, buffer(56).putInt(ZIP64_END).putLong(44).putShort(ZIP64).putShort(ZIP64).putInt(0).putInt(0)
                    .putLong(files).putLong(files).putLong(size).putLong(offset));
            write(out, buffer(20).putInt(ZIP64_LOCATOR).putInt(0).putLong(zip64End).putInt(1));
        }
        short count = (short) Math.min(files, MAX_SHORT);
        write(out, buffer(22).putInt(END).putShort((short) 0).putShort((short) 0).putShort(count).putShort(count)
                .putInt(field(size)).putInt(field(offset)).putShort((short) 0));
        out.flush();
    }

    /** Releases the temporary file; an archive not finished before is not one. */
    @Override
    public void close() throws IOException {
        deflater.end();
        directoryFile.close();
    }

    private static int field(long value) {
        return (int) Math.min(value, MAX_INT);
    }

    private static ByteBuffer buffer(int bytes) {
        return ByteBuffer.allocate(bytes).order(ByteOrder.LITTLE_ENDIAN);
    }

    private static void write(OutputStream to, ByteBuffer bytes) throws IOException {
        to.write(bytes.array(), 0, bytes.position());
    }
}

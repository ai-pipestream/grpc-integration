package ai.pipestream.okf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.zip.Deflater;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipInputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OkfZipTest {

    private static final Instant AT = Instant.parse("2026-08-23T12:34:56Z");

    @TempDir
    Path dir;

    /** Writes whole pages of zeros as holes, so a file of gigabytes of them takes little disk. */
    private static final class SparseFile extends OutputStream {

        private static final int PAGE = 4096;
        private final FileChannel file;
        private final byte[] page = new byte[PAGE];
        private int filled;

        SparseFile(Path path) throws IOException {
            file = FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE,
                    StandardOpenOption.SPARSE);
        }

        @Override
        public void write(int b) throws IOException {
            write(new byte[] {(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] bytes, int offset, int length) throws IOException {
            int from = offset;
            int left = length;
            while (left > 0) {
                int taken = Math.min(left, PAGE - filled);
                System.arraycopy(bytes, from, page, filled, taken);
                filled += taken;
                from += taken;
                left -= taken;
                if (filled == PAGE) {
                    page();
                }
            }
        }

        private void page() throws IOException {
            if (Arrays.mismatch(page, 0, filled, new byte[PAGE], 0, filled) < 0) {
                file.position(file.position() + filled);
            } else {
                file.write(ByteBuffer.wrap(page, 0, filled));
            }
            filled = 0;
        }

        @Override
        public void close() throws IOException {
            page();
            file.close();
        }
    }

    private static MeasuredContent text(String text) {
        return MeasuredContent.of(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String read(ZipFile zip, String path) throws IOException {
        return new String(zip.getInputStream(zip.getEntry(path)).readAllBytes(), StandardCharsets.UTF_8);
    }

    @Test
    void readersFindEveryFileInOrder() throws Exception {
        Path file = dir.resolve("bundle.zip");
        String page = "---\ntype: Page\n---\n" + "lorem ipsum ".repeat(5000);
        try (OutputStream out = Files.newOutputStream(file); OkfZip zip = new OkfZip(out, AT)) {
            zip.add("index.md", text("# Bundle\n"));
            zip.add("pages/\u00e9t\u00e9.md", text(page));
            zip.add("pages/empty.md", MeasuredContent.EMPTY);
            zip.finish();
        }

        try (ZipFile zip = new ZipFile(file.toFile())) {
            assertThat(zip.stream()).extracting(ZipEntry::getName)
                    .containsExactly("index.md", "pages/\u00e9t\u00e9.md", "pages/empty.md");
            assertThat(read(zip, "pages/\u00e9t\u00e9.md")).isEqualTo(page);
            assertThat(read(zip, "pages/empty.md")).isEmpty();
            assertThat(zip.getEntry("index.md").getTimeLocal()).isEqualTo(LocalDateTime.parse("2026-08-23T12:34:56"));
        }
        try (ZipInputStream in = new ZipInputStream(Files.newInputStream(file))) {
            for (String expected : List.of("# Bundle\n", page, "")) {
                assertThat(in.getNextEntry()).isNotNull();
                assertThat(new String(in.readAllBytes(), StandardCharsets.UTF_8)).isEqualTo(expected);
            }
            assertThat(in.getNextEntry()).isNull();
        }
        assertThat(Files.size(file)).isLessThan(page.length() / 10);
    }

    @Test
    void moreFilesThanAShortCounts() throws Exception {
        Path file = dir.resolve("bundle.zip");
        int files = 70_000;
        try (OutputStream out = new BufferedOutputStream(Files.newOutputStream(file));
                OkfZip zip = new OkfZip(out, AT)) {
            for (int i = 0; i < files; i++) {
                zip.add("pages/" + i + ".md", text("page " + i));
            }
            zip.finish();
        }

        try (ZipFile zip = new ZipFile(file.toFile())) {
            assertThat(zip.size()).isEqualTo(files);
            assertThat(read(zip, "pages/69999.md")).isEqualTo("page 69999");
        }
    }

    /** One file whose size, compressed size and the offset of the file after it are all past 32 bits. */
    @Test
    void sizesAndOffsetsPastFourGibibytes() throws Exception {
        Path file = dir.resolve("bundle.zip");
        long large = (1L << 32) + 12_345;
        byte[] zeros = new byte[1 << 20];
        try (OutputStream out = new SparseFile(file); OkfZip zip = new OkfZip(out, AT, Deflater.NO_COMPRESSION)) {
            zip.add("large.md", new MeasuredContent(large, "", to -> {
                for (long left = large; left > 0; left -= Math.min(left, zeros.length)) {
                    to.write(zeros, 0, (int) Math.min(left, zeros.length));
                }
            }));
            zip.add("after.md", text("after the large one"));
            zip.finish();
        }

        assertThat(Files.size(file)).isGreaterThan(large);
        try (ZipFile zip = new ZipFile(file.toFile())) {
            assertThat(zip.getEntry("large.md").getSize()).isEqualTo(large);
            assertThat(zip.getEntry("large.md").getCompressedSize()).isGreaterThan(large);
            assertThat(read(zip, "after.md")).isEqualTo("after the large one");
        }
        try (ZipInputStream in = new ZipInputStream(new BufferedInputStream(Files.newInputStream(file), 1 << 20))) {
            assertThat(in.getNextEntry()).isNotNull();
            in.closeEntry();
            assertThat(in.getNextEntry().getName()).isEqualTo("after.md");
            assertThat(new String(in.readAllBytes(), StandardCharsets.UTF_8)).isEqualTo("after the large one");
        }
    }

    @Test
    void aContentOfAnotherLengthThanMeasuredFails() throws Exception {
        try (OkfZip zip = new OkfZip(OutputStream.nullOutputStream(), AT)) {
            assertThatThrownBy(() -> zip.add("a.md", new MeasuredContent(3, "", out -> out.write(new byte[2]))))
                    .isInstanceOf(IOException.class).hasMessageContaining("3 bytes was written as 2");
        }
    }
}

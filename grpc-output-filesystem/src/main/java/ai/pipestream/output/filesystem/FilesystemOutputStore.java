package ai.pipestream.output.filesystem;

import ai.pipestream.output.ObjectKeys;
import ai.pipestream.output.OutputObject;
import ai.pipestream.output.OutputStore;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Writes objects under a local directory. An object is written to
 * {@value #PARTIAL_DIRECTORY} in that directory, forced to disk and then
 * renamed to its key, so the directory and what is under it must be one
 * filesystem.
 */
public final class FilesystemOutputStore implements OutputStore {

    /** Where objects are while they are being written. */
    static final String PARTIAL_DIRECTORY = ".partial";
    /** How long a file in {@value #PARTIAL_DIRECTORY} has had no byte written when its writer is gone. */
    static final Duration ABANDONED = Duration.ofHours(1);

    /** The longest file name, in bytes, of the common filesystems. */
    private static final int MAX_NAME_BYTES = 255;
    private static final int BUFFER_BYTES = 64 * 1024;

    private final Path root;
    private final Path partial;

    private FilesystemOutputStore(Path root) {
        this.root = root;
        this.partial = root.resolve(PARTIAL_DIRECTORY);
    }

    /**
     * Opens a store over a directory, creating it when missing, and removes
     * what a process that stopped while writing left in {@value #PARTIAL_DIRECTORY}.
     *
     * @param root the directory
     * @return the store
     * @throws IOException when the directory cannot be created or read
     */
    public static FilesystemOutputStore open(Path root) throws IOException {
        Objects.requireNonNull(root, "root");
        Files.createDirectories(root);
        FilesystemOutputStore store = new FilesystemOutputStore(root);
        store.removeAbandoned(Instant.now().minus(ABANDONED));
        return store;
    }

    private void removeAbandoned(Instant before) throws IOException {
        if (!Files.isDirectory(partial)) {
            return;
        }
        try (DirectoryStream<Path> files = Files.newDirectoryStream(partial)) {
            for (Path file : files) {
                if (Files.getLastModifiedTime(file).toInstant().isBefore(before)) {
                    Files.deleteIfExists(file);
                }
            }
        }
    }

    @Override
    public void requireKey(String key) {
        target(key);
    }

    @Override
    public void put(OutputObject object) throws IOException {
        Path target = target(object.key());
        Files.createDirectories(partial);
        Files.createDirectories(target.getParent());
        Path writing = partial.resolve(UUID.randomUUID().toString());
        try {
            try (FileChannel file = FileChannel.open(writing, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE)) {
                OutputStream out = new BufferedOutputStream(Channels.newOutputStream(file), BUFFER_BYTES);
                object.content().writeTo(out);
                out.flush();
                file.force(true);
            }
            Files.move(writing, target, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException | RuntimeException e) {
            try {
                Files.deleteIfExists(writing);
            } catch (IOException left) {
                e.addSuppressed(left);
            }
            throw e;
        }
    }

    @Override
    public void delete(String key) throws IOException {
        Files.deleteIfExists(target(key));
    }

    private Path target(String key) {
        Path relative = Path.of(ObjectKeys.require(key));
        for (Path name : relative) {
            if (name.toString().getBytes(StandardCharsets.UTF_8).length > MAX_NAME_BYTES) {
                throw new IllegalArgumentException("a name of output key " + key + " is longer than "
                        + MAX_NAME_BYTES + " bytes");
            }
        }
        if (relative.startsWith(PARTIAL_DIRECTORY)) {
            throw new IllegalArgumentException("output key " + key + " is under " + PARTIAL_DIRECTORY);
        }
        return root.resolve(relative);
    }

    /**
     * The directory written to.
     *
     * @return the root
     */
    public Path root() {
        return root;
    }
}

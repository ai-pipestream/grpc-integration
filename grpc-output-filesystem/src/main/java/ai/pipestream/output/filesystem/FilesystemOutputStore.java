package ai.pipestream.output.filesystem;

import ai.pipestream.output.OutputObject;
import ai.pipestream.output.OutputStore;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;

/** Writes objects under a local directory. */
public final class FilesystemOutputStore implements OutputStore {

    private final Path root;

    private FilesystemOutputStore(Path root) {
        this.root = root;
    }

    /**
     * Opens a store over a directory, creating it when missing.
     *
     * @param root the directory
     * @return the store
     * @throws IOException when the directory cannot be created
     */
    public static FilesystemOutputStore open(Path root) throws IOException {
        Objects.requireNonNull(root, "root");
        Files.createDirectories(root);
        return new FilesystemOutputStore(root);
    }

    @Override
    public void put(OutputObject object) throws IOException {
        Path target = root.resolve(object.key()).normalize();
        if (!target.startsWith(root.normalize())) {
            throw new IOException("refusing to write outside store root: " + object.key());
        }
        if (target.getParent() != null) {
            Files.createDirectories(target.getParent());
        }
        Files.write(target, object.content());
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

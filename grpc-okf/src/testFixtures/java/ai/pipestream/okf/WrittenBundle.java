package ai.pipestream.okf;

import ai.pipestream.okf.v1.OkfBundleInfo;
import ai.pipestream.okf.warc.WarcParse;
import ai.pipestream.output.ObjectKeys;
import ai.pipestream.output.OutputObject;
import ai.pipestream.output.OutputStore;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

/** A bundle written to memory, for tests to read back; as a store it holds whatever is put to it. */
public class WrittenBundle implements OutputStore {

    private final Map<String, byte[]> files = new TreeMap<>();
    private final List<String> log = new ArrayList<>();

    /**
     * Writes the tree and the archives of entries without a prefix.
     *
     * @param info title, description and software
     * @param generatedBy actor
     * @param at generation instant
     * @param entries the entries
     * @return what was written
     * @throws IOException when a file cannot be written
     */
    public static WrittenBundle of(OkfBundleInfo info, String generatedBy, Instant at,
            Collection<CatalogEntry> entries) throws IOException {
        WrittenBundle written = new WrittenBundle();
        KnowledgeBundle bundle = new KnowledgeBundle(info, generatedBy, at, new ListedEntries(entries));
        bundle.writeTree(written, "");
        for (KnowledgeBundle.Archive archive : KnowledgeBundle.Archive.values()) {
            bundle.writeArchive(archive, written, "");
        }
        return written;
    }

    @Override
    public void requireKey(String key) {
        ObjectKeys.require(key);
    }

    @Override
    public void put(OutputObject object) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        object.content().writeTo(bytes);
        files.put(object.key(), bytes.toByteArray());
        log.add("put " + object.key());
    }

    @Override
    public void delete(String key) {
        files.remove(key);
        log.add("delete " + key);
    }

    /** The files by key. */
    public Map<String, byte[]> files() {
        return files;
    }

    /** The puts and deletes in the order they were made. */
    public List<String> log() {
        return log;
    }

    /** A file as text. */
    public String text(String key) {
        byte[] bytes = files.get(key);
        if (bytes == null) {
            throw new AssertionError("no " + key + " in " + files.keySet());
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /** The files in {@code bundle.zip} by path. */
    public Map<String, byte[]> zip() throws IOException {
        Map<String, byte[]> found = new TreeMap<>();
        try (ZipInputStream in = new ZipInputStream(new ByteArrayInputStream(
                files.get(KnowledgeBundle.Archive.ZIP.key(""))))) {
            for (ZipEntry entry = in.getNextEntry(); entry != null; entry = in.getNextEntry()) {
                found.put(entry.getName(), in.readAllBytes());
            }
        }
        return found;
    }

    /** The records in {@code bundle.warc.gz}. */
    public List<WarcParse.Record> warc() throws IOException {
        try (GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(
                files.get(KnowledgeBundle.Archive.WARC.key(""))))) {
            return WarcParse.parse(in.readAllBytes());
        }
    }

    /** What {@link OkfConformance} finds wrong with the files of the tree. */
    public List<String> violations() {
        List<String> violations = new ArrayList<>();
        String tree = KnowledgeBundle.TREE + "/";
        files.keySet().stream().filter(key -> key.startsWith(tree)).forEach(key ->
                violations.addAll(OkfConformance.check(key.substring(tree.length()), text(key))));
        return violations;
    }
}

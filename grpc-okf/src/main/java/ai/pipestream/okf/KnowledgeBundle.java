package ai.pipestream.okf;

import ai.pipestream.okf.v1.OkfBundleInfo;
import ai.pipestream.okf.warc.WarcArchive;
import ai.pipestream.output.ObjectKeys;
import ai.pipestream.output.OutputContent;
import ai.pipestream.output.OutputObject;
import ai.pipestream.output.OutputStore;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.zip.GZIPOutputStream;

/**
 * Writes the entries of a bundle to an output store: the OKF tree under
 * {@code okf/} and, beside it, each {@link Archive} asked for. Entries are
 * read one at a time and every file is streamed, so what is held in memory
 * does not grow with the number of entries or the size of a resource.
 */
public final class KnowledgeBundle {

    /** Directory of the OKF tree. */
    public static final String TREE = "okf";
    /** The collection page, in the tree and in the WARC. */
    static final String COLLECTION = "collection.html";

    private static final String MARKDOWN = "text/markdown; charset=utf-8";
    private static final String HTML = "text/html; charset=utf-8";

    /** One file that holds every entry of a bundle, beside its tree. */
    public enum Archive {
        /** The tree as a zip, {@code bundle.zip}. */
        ZIP("bundle.zip"),
        /** The resources and their markdown as a WARC 1.1 archive, {@code bundle.warc.gz}. */
        WARC("bundle.warc.gz");

        private final String file;

        Archive(String file) {
            this.file = file;
        }

        /**
         * Where the archive of a bundle is.
         *
         * @param prefix the bundle's store prefix, or blank
         * @return its key
         */
        public String key(String prefix) {
            return ObjectKeys.under(prefix, file);
        }
    }

    private final OkfBundleInfo info;
    private final String generatedBy;
    private final Instant at;
    private final BundleEntries entries;

    /** A file of the tree that belongs to no single entry. */
    private record NavFile(String path, OutputContent content, String mediaType) {
    }

    /** Text written through a {@link Writer}. */
    @FunctionalInterface
    private interface Text {
        void writeTo(Writer out) throws IOException;
    }

    /**
     * A bundle of entries.
     *
     * @param info title, description and producing software
     * @param generatedBy actor string
     * @param at generation instant
     * @param entries the entries
     */
    public KnowledgeBundle(OkfBundleInfo info, String generatedBy, Instant at, BundleEntries entries) {
        this.info = Objects.requireNonNull(info, "info");
        this.generatedBy = Objects.requireNonNull(generatedBy, "generatedBy");
        this.at = Objects.requireNonNull(at, "at");
        this.entries = Objects.requireNonNull(entries, "entries");
    }

    /**
     * Brings the tree at {@code {prefix}/okf/} up to date: writes the
     * changed concept files, then the nested indexes, skills, collection
     * page and log, then the root index, and removes the files of no entry
     * last. No index names a file that is not there.
     *
     * @param store destination
     * @param prefix store prefix, or blank
     * @throws IOException if a write fails
     */
    public void writeTree(OutputStore store, String prefix) throws IOException {
        String tree = ObjectKeys.under(prefix, TREE);
        entries.changed(entry -> store.put(OutputObject.of(ObjectKeys.join(tree, entry.path()),
                markdown(entry.concept()), MARKDOWN)));
        navigation(file -> store.put(new OutputObject(ObjectKeys.join(tree, file.path()), file.content(),
                file.mediaType())));
        entries.removed(path -> store.delete(ObjectKeys.join(tree, path)));
    }

    /**
     * Writes an archive of every entry, replaced as a whole.
     *
     * @param archive the archive
     * @param store destination
     * @param prefix store prefix, or blank
     * @throws IOException if the write fails
     */
    public void writeArchive(Archive archive, OutputStore store, String prefix) throws IOException {
        store.put(switch (archive) {
            case ZIP -> new OutputObject(archive.key(prefix), this::zip, "application/zip");
            case WARC -> new OutputObject(archive.key(prefix), this::warc, "application/gzip");
        });
    }

    private void zip(OutputStream out) throws IOException {
        try (OkfZip zip = new OkfZip(out, at)) {
            navigation(file -> zip.add(file.path(), MeasuredContent.measure(file.content())));
            entries.entries(entry -> zip.add(entry.path(), MeasuredContent.of(markdown(entry.concept()))));
            zip.finish();
        }
    }

    private void warc(OutputStream out) throws IOException {
        GZIPOutputStream gzip = new GZIPOutputStream(out);
        WarcArchive.write(gzip, at, info.getSoftware(), entries, MeasuredContent.measure(text(this::collection)));
        gzip.finish();
    }

    /** Hands out the files of the tree that belong to no single entry, the root index last. */
    private void navigation(BundleEntries.Visitor<NavFile> visitor) throws IOException {
        entries.directories(directory -> {
            if (!directory.isEmpty()) {
                visitor.accept(new NavFile(directory + "/index.md", text(out -> nestedIndex(out, directory)),
                        MARKDOWN));
            }
        });
        visitor.accept(skill(OkfSkills.COMPUTATION_PATH, OkfSkills.computation(generatedBy, at)));
        visitor.accept(skill(OkfSkills.EXECUTOR_PATH, OkfSkills.executorSkill(generatedBy, at)));
        visitor.accept(skill(OkfSkills.ATTESTER_PATH, OkfSkills.attester(generatedBy, at)));
        visitor.accept(new NavFile(COLLECTION, text(this::collection), HTML));
        visitor.accept(new NavFile("log.md", text(out -> out.write(OkfNav.log(info.getTitle(), at, List.of(
                "* **Creation**: Generated " + entries.count() + " concepts through the OKF sink as "
                        + generatedBy + ".")))), MARKDOWN));
        visitor.accept(new NavFile("index.md", text(this::rootIndex), MARKDOWN));
    }

    private static NavFile skill(String path, OkfConcept concept) {
        return new NavFile(path, OutputContent.of(markdown(concept)), MARKDOWN);
    }

    private void rootIndex(Writer out) throws IOException {
        OkfNav.rootHeading(out, info.getTitle(), info.getDescription());
        entries.directories(directory -> {
            OkfNav.section(out, directory.isEmpty() ? "Concepts" : directory);
            entries.listings(directory, listing -> OkfNav.item(out, listing.title(), listing.path(),
                    listing.description()));
            out.write('\n');
        });
        OkfNav.section(out, OkfSkills.COMPUTATION_SECTION);
        OkfNav.item(out, OkfSkills.COMPUTATION_TITLE, OkfSkills.COMPUTATION_PATH, OkfSkills.COMPUTATION_DESCRIPTION);
    }

    private void nestedIndex(Writer out, String directory) throws IOException {
        OkfNav.section(out, directory);
        entries.listings(directory, listing -> OkfNav.item(out, listing.title(),
                listing.path().substring(directory.length() + 1), listing.description()));
    }

    private void collection(Writer out) throws IOException {
        CollectionPage.open(out, info.getTitle(), info.getDescription());
        entries.directories(directory -> entries.listings(directory, listing -> CollectionPage.link(out, listing)));
        CollectionPage.close(out);
    }

    private static OutputContent text(Text text) {
        return out -> {
            Writer writer = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8));
            text.writeTo(writer);
            writer.flush();
        };
    }

    private static byte[] markdown(OkfConcept concept) {
        return OkfYaml.render(concept).getBytes(StandardCharsets.UTF_8);
    }
}

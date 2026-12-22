package ai.pipestream.okf;

import ai.pipestream.okf.v1.OkfAttribute;
import ai.pipestream.okf.v1.OkfBody;
import ai.pipestream.okf.v1.OkfConcept;
import ai.pipestream.okf.v1.OkfEntry;
import ai.pipestream.okf.v1.OkfFact;
import ai.pipestream.okf.v1.OkfRow;
import ai.pipestream.okf.v1.OkfSource;
import ai.pipestream.okf.v1.OkfTable;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.List;

/** Renders {@link OkfEntry} values as the bundle writer's catalog entries. */
public final class OkfEntries {

    private OkfEntries() {
    }

    /**
     * Refuses an entry a bundle cannot hold, so that one kept can always be written.
     *
     * @param entry the entry
     * @throws IllegalArgumentException when its path is not that of a concept file ({@link
     *     OkfPaths#requireConcept}), a field breaks an OKF rule, such as a concept without a type, or the
     *     rendered concept is not conformant
     */
    public static void require(OkfEntry entry) {
        OkfPaths.requireConcept(entry.getPath());
        CatalogEntry catalog = catalogEntry(entry, null);
        List<String> violations = OkfConformance.check(catalog.path(), OkfYaml.render(catalog.concept()));
        if (!violations.isEmpty()) {
            throw new IllegalArgumentException(String.join("; ", violations));
        }
    }

    /**
     * The catalog entry of an entry whose resource, if it has one, is its {@code resource_body}.
     *
     * @param entry the entry
     * @return the catalog entry
     * @throws IllegalArgumentException when the entry breaks an OKF rule, such as a concept without a type
     */
    public static CatalogEntry catalogEntry(OkfEntry entry) {
        return catalogEntry(entry, entry.hasResourceBody()
                ? MeasuredContent.of(entry.getResourceBody().toByteArray()) : null);
    }

    /**
     * The catalog entry of an entry whose resource is held elsewhere.
     *
     * @param entry the entry; its own {@code resource} is not read
     * @param resource the resource's bytes, or {@code null} when they were not read
     * @return the catalog entry
     * @throws IllegalArgumentException when the entry breaks an OKF rule, such as a concept without a type
     */
    public static CatalogEntry catalogEntry(OkfEntry entry, MeasuredContent resource) {
        ai.pipestream.okf.OkfConcept concept = concept(entry.getConcept());
        if (resource == null) {
            return CatalogEntry.notFetched(entry.getPath(), concept, entry.getTargetUri(), entry.getMediaType(),
                    entry.getKind());
        }
        return new CatalogEntry(entry.getPath(), concept, entry.getTargetUri(), entry.getMediaType(), resource,
                entry.getKind());
    }

    private static ai.pipestream.okf.OkfConcept concept(OkfConcept concept) {
        ai.pipestream.okf.OkfConcept.Builder builder = ai.pipestream.okf.OkfConcept.of(concept.getType())
                .title(blankless(concept.getTitle()))
                .description(blankless(concept.getDescription()))
                .resource(blankless(concept.getResource()))
                .tags(concept.getTagsList())
                .runtime(blankless(concept.getRuntime()))
                .computation(blankless(concept.getComputation()))
                .body(body(concept.getBody()));
        concept.getSourcesList().forEach(source -> builder.source(source(source)));
        if (concept.hasUsageWindow()) {
            builder.usageWindow(window(concept.getUsageWindow()));
        }
        if (concept.hasGenerated()) {
            builder.generated(new ai.pipestream.okf.OkfConcept.Generated(concept.getGenerated().getBy(),
                    instant(concept.getGenerated().getAt())));
        }
        concept.getVerifiedList().forEach(verified -> builder.verified(
                new ai.pipestream.okf.OkfConcept.Verified(verified.getBy(), instant(verified.getAt()))));
        status(concept, builder);
        if (concept.hasStaleAfter()) {
            builder.staleAfter(instant(concept.getStaleAfter()));
        }
        concept.getParametersList().forEach(parameter -> builder.parameter(new ai.pipestream.okf.OkfConcept
                .Parameter(parameter.getName(), parameter.getType(), parameter.getRequired())));
        if (concept.hasExecutor()) {
            builder.executor(new ai.pipestream.okf.OkfConcept.Executor(concept.getExecutor().getResource(),
                    concept.getExecutor().getReceiptList()));
        }
        if (concept.hasAttester()) {
            builder.attester(new ai.pipestream.okf.OkfConcept.Attester(concept.getAttester().getResource()));
        }
        for (OkfAttribute attribute : concept.getAttributesList()) {
            builder.extra(attribute.getKey(), attribute.getValue());
        }
        return builder.build();
    }

    private static void status(OkfConcept concept, ai.pipestream.okf.OkfConcept.Builder builder) {
        switch (concept.getStatus()) {
            case OKF_STATUS_DRAFT -> builder.status(ai.pipestream.okf.OkfConcept.Status.DRAFT);
            case OKF_STATUS_STABLE -> builder.status(ai.pipestream.okf.OkfConcept.Status.STABLE);
            case OKF_STATUS_DEPRECATED -> builder.status(ai.pipestream.okf.OkfConcept.Status.DEPRECATED);
            case OKF_STATUS_UNSPECIFIED -> {
            }
            case UNRECOGNIZED -> throw new IllegalArgumentException("unknown OKF status "
                    + concept.getStatusValue());
        }
    }

    private static ai.pipestream.okf.OkfConcept.Source source(OkfSource source) {
        return new ai.pipestream.okf.OkfConcept.Source(blankless(source.getId()), source.getResource(),
                blankless(source.getTitle()), blankless(source.getAuthor()),
                source.hasUsageCount() ? source.getUsageCount() : null,
                source.hasLastModified() ? instant(source.getLastModified()) : null,
                source.hasUsageWindow() ? window(source.getUsageWindow()) : null);
    }

    private static ai.pipestream.okf.OkfConcept.UsageWindow window(ai.pipestream.okf.v1.OkfUsageWindow window) {
        return new ai.pipestream.okf.OkfConcept.UsageWindow(
                window.hasFrom() ? instant(window.getFrom()) : null,
                window.hasTo() ? instant(window.getTo()) : null);
    }

    /**
     * The markdown of a body: text; a blank line when more follows; each fact
     * as {@code * label: value}; each table under its heading, with {@code |}
     * and line breaks in cells escaped.
     *
     * @param body the body
     * @return the markdown
     */
    static String body(OkfBody body) {
        StringBuilder out = new StringBuilder(body.getText());
        if (!body.getText().isEmpty() && (body.getFactsCount() > 0 || body.getTablesCount() > 0)) {
            out.append("\n\n");
        }
        for (OkfFact fact : body.getFactsList()) {
            out.append("* ").append(fact.getLabel()).append(": ").append(fact.getValue()).append('\n');
        }
        for (OkfTable table : body.getTablesList()) {
            table(out, table);
        }
        return out.toString();
    }

    private static void table(StringBuilder out, OkfTable table) {
        if (!table.getHeading().isEmpty()) {
            out.append("\n## ").append(table.getHeading()).append("\n\n");
        }
        row(out, table.getColumnsList());
        out.append('|');
        table.getColumnsList().forEach(column -> out.append(" --- |"));
        out.append('\n');
        for (OkfRow row : table.getRowsList()) {
            if (row.getCellsCount() != table.getColumnsCount()) {
                throw new IllegalArgumentException("OKF table '" + table.getHeading() + "' has "
                        + table.getColumnsCount() + " columns and a row of " + row.getCellsCount() + " cells");
            }
            row(out, row.getCellsList());
        }
    }

    private static void row(StringBuilder out, Iterable<String> cells) {
        out.append('|');
        for (String cell : cells) {
            out.append(' ').append(cell.replace("|", "\\|").replace("\n", " ")).append(" |");
        }
        out.append('\n');
    }

    private static String blankless(String value) {
        return value.isEmpty() ? null : value;
    }

    private static Instant instant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }
}

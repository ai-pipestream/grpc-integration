package ai.pipestream.okf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.okf.v1.OkfAttribute;
import ai.pipestream.okf.v1.OkfBody;
import ai.pipestream.okf.v1.OkfConcept;
import ai.pipestream.okf.v1.OkfEntry;
import ai.pipestream.okf.v1.OkfFact;
import ai.pipestream.okf.v1.OkfGenerated;
import ai.pipestream.okf.v1.OkfRow;
import ai.pipestream.okf.v1.OkfSource;
import ai.pipestream.okf.v1.OkfStatus;
import ai.pipestream.okf.v1.OkfTable;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class OkfEntriesTest {

    private static final Timestamp AT = Timestamp.newBuilder().setSeconds(1_700_000_000L).build();

    @Test
    void convertsAnEntryToTheCatalogEntryTheWriterSaves() {
        OkfEntry entry = OkfEntry.newBuilder().setPath("pages/p1.md").setTargetUri("https://example.invalid/p1")
                .setMediaType("text/html").setKind("page").setResourceBody(ByteString.copyFromUtf8("<p>hi</p>"))
                .setConcept(OkfConcept.newBuilder().setType("Page").setTitle("P1").addTags("a").addTags("b")
                        .setStatus(OkfStatus.OKF_STATUS_DEPRECATED)
                        .addSources(OkfSource.newBuilder().setResource("https://example.invalid/p1").setTitle("P1"))
                        .setGenerated(OkfGenerated.newBuilder().setBy("process:test").setAt(AT))
                        .addAttributes(OkfAttribute.newBuilder().setKey("z").setValue("1"))
                        .addAttributes(OkfAttribute.newBuilder().setKey("a").setValue("2"))
                        .setBody(OkfBody.newBuilder().setText("Hello")))
                .build();

        CatalogEntry converted = OkfEntries.catalogEntry(entry);

        assertThat(converted.path()).isEqualTo("pages/p1.md");
        assertThat(converted.captured()).isTrue();
        assertThat(converted.resourceBody()).asString().isEqualTo("<p>hi</p>");
        assertThat(converted.concept().type()).isEqualTo("Page");
        assertThat(converted.concept().title()).hasValue("P1");
        assertThat(converted.concept().tags()).containsExactly("a", "b");
        assertThat(converted.concept().status()).hasValue(ai.pipestream.okf.OkfConcept.Status.DEPRECATED);
        assertThat(converted.concept().sources()).singleElement()
                .satisfies(source -> assertThat(source.resource()).isEqualTo("https://example.invalid/p1"));
        assertThat(converted.concept().generated()).hasValueSatisfying(generated ->
                assertThat(generated.at()).isEqualTo(Instant.ofEpochSecond(AT.getSeconds())));
        assertThat(converted.concept().extra().keySet()).containsExactly("z", "a");
        assertThat(converted.concept().body()).isEqualTo("Hello");
    }

    @Test
    void anEntryWithoutAResourceBodyWasNotFetched() {
        CatalogEntry converted = OkfEntries.catalogEntry(OkfEntry.newBuilder().setPath("pages/p1.md")
                .setTargetUri("https://example.invalid/p1").setMediaType("text/html").setKind("page")
                .setConcept(OkfConcept.newBuilder().setType("Page")).build());

        assertThat(converted.captured()).isFalse();
    }

    @Test
    void refusesWhatTheWriterWouldRefuse() {
        OkfEntry valid = OkfEntry.newBuilder().setPath("pages/p1.md").setTargetUri("https://example.invalid/p1")
                .setMediaType("text/html").setKind("page").setConcept(OkfConcept.newBuilder().setType("Page"))
                .build();

        assertThatThrownBy(() -> OkfEntries.catalogEntry(valid.toBuilder().setConcept(OkfConcept.getDefaultInstance())
                .build())).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("type");
        assertThatThrownBy(() -> OkfEntries.catalogEntry(valid.toBuilder().setTargetUri("").build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("targetUri");
        assertThatThrownBy(() -> OkfEntries.catalogEntry(valid.toBuilder().setConcept(valid.getConcept().toBuilder()
                .addSources(OkfSource.getDefaultInstance())).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("resource");
    }

    @Test
    void rendersTextFactsAndTablesAsMarkdown() {
        OkfBody body = OkfBody.newBuilder().setText("Intro")
                .addFacts(OkfFact.newBuilder().setLabel("Owner").setValue("Ann"))
                .addTables(OkfTable.newBuilder().setHeading("Columns").addColumns("Name").addColumns("Value")
                        .addRows(OkfRow.newBuilder().addCells("a|b").addCells("line\nbreak")))
                .build();

        assertThat(OkfEntries.body(body)).isEqualTo("""
                Intro

                * Owner: Ann

                ## Columns

                | Name | Value |
                | --- | --- |
                | a\\|b | line break |
                """);
        assertThat(OkfEntries.body(OkfBody.newBuilder().setText("Only").build())).isEqualTo("Only");
    }

    @Test
    void refusesARowWithAnotherCellCount() {
        OkfBody body = OkfBody.newBuilder().addTables(OkfTable.newBuilder().setHeading("T").addColumns("A")
                .addRows(OkfRow.newBuilder().addCells("1").addCells("2"))).build();

        assertThatThrownBy(() -> OkfEntries.body(body)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("1 columns and a row of 2 cells");
    }
}

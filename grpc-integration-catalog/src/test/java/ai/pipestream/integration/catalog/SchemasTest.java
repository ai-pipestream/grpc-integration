package ai.pipestream.integration.catalog;

import ai.pipestream.integration.catalog.Schemas.Types;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumValueDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.OneofDescriptorProto;
import com.google.protobuf.TimestampProto;
import org.junit.jupiter.api.Test;

import java.util.HexFormat;
import java.util.List;
import java.util.function.Consumer;

import static ai.pipestream.integration.catalog.CatalogFixtures.confluenceFile;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluenceTypes;
import static ai.pipestream.integration.catalog.CatalogFixtures.field;
import static ai.pipestream.integration.catalog.CatalogFixtures.file;
import static ai.pipestream.integration.catalog.CatalogFixtures.message;
import static ai.pipestream.integration.catalog.CatalogFixtures.set;
import static ai.pipestream.integration.catalog.CatalogFixtures.text;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Fingerprints, type resolution and the compatibility check of descriptor sets. */
class SchemasTest {

    private static FileDescriptorProto.Builder colours() {
        return file("fixtures/colours.proto", "fixtures.colours",
                message("Paint", text("name", 1),
                        field("colour", 2, FieldDescriptorProto.Type.TYPE_ENUM).setTypeName(".fixtures.colours.Colour"),
                        text("hex", 3), text("rgb", 4))
                        .addNestedType(message("Layer", text("label", 1))))
                .addEnumType(EnumDescriptorProto.newBuilder().setName("Colour")
                        .addValue(EnumValueDescriptorProto.newBuilder().setName("COLOUR_UNSPECIFIED").setNumber(0))
                        .addValue(EnumValueDescriptorProto.newBuilder().setName("COLOUR_RED").setNumber(1)));
    }

    private static List<String> breaks(Consumer<FileDescriptorProto.Builder> change) {
        FileDescriptorProto.Builder next = colours();
        change.accept(next);
        return Schemas.breaks(Schemas.types(set(colours())), Schemas.types(set(next)));
    }

    // ---- fingerprint --------------------------------------------------------------

    @Test
    void theFingerprintDoesNotDependOnTheOrderOfTheFiles() {
        String forward = Schemas.fingerprint(set(confluenceFile(), colours()));
        String backward = Schemas.fingerprint(set(colours(), confluenceFile()));

        assertThat(forward).isEqualTo(backward).hasSize(64);
        assertThat(HexFormat.of().formatHex(HexFormat.of().parseHex(forward))).isEqualTo(forward);
        assertThat(Schemas.fingerprint(confluenceTypes())).isNotEqualTo(forward);
        assertThat(Schemas.fingerprint(set(confluenceFile().setPackage("fixtures.other"))))
                .isNotEqualTo(Schemas.fingerprint(confluenceTypes()));
    }

    // ---- types --------------------------------------------------------------------

    @Test
    void typesAreResolvedByFullNameNestedOnesIncluded() {
        Types types = Schemas.types(set(colours(), confluenceFile()));

        assertThat(types.messages().keySet()).containsExactly(
                "fixtures.colours.Paint", "fixtures.colours.Paint.Layer", "fixtures.confluence.Limits",
                "fixtures.confluence.Page", "fixtures.confluence.Secrets", "fixtures.confluence.Settings");
        assertThat(types.enums().keySet()).containsExactly("fixtures.colours.Colour");
        assertThat(types.message("fixtures.confluence.Settings").findFieldByName("limits").getMessageType())
                .isSameAs(types.message("fixtures.confluence.Limits"));
        assertThat(types.message("fixtures.unknown.Thing")).isNull();
        assertThat(Schemas.types(FileDescriptorSet.getDefaultInstance()).messages()).isEmpty();
    }

    @Test
    void aSetThatImportsAFileItHoldsBuildsInAnyOrder() {
        FileDescriptorProto.Builder stamped = file("fixtures/stamped.proto", "fixtures.stamped",
                message("Stamped", field("at", 1, FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".google.protobuf.Timestamp")))
                .addDependency("google/protobuf/timestamp.proto");
        FileDescriptorProto.Builder timestamp = TimestampProto.getDescriptor().toProto().toBuilder();

        Types types = Schemas.types(set(stamped, timestamp));

        assertThat(types.message("fixtures.stamped.Stamped").findFieldByName("at").getMessageType().getFullName())
                .isEqualTo("google.protobuf.Timestamp");
        assertThatThrownBy(() -> Schemas.types(set(stamped)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("imports google/protobuf/timestamp.proto, which is not in the descriptor set");
    }

    @Test
    void aSetThatNamesAFileTwiceImportsInACircleOrDoesNotBuildIsRefused() {
        FileDescriptorProto.Builder a = file("a.proto", "fixtures.a").addDependency("b.proto");
        FileDescriptorProto.Builder b = file("b.proto", "fixtures.b").addDependency("a.proto");
        FileDescriptorProto.Builder dangling = file("c.proto", "fixtures.c",
                message("Holder", field("held", 1, FieldDescriptorProto.Type.TYPE_MESSAGE)
                        .setTypeName(".fixtures.c.Missing")));

        assertThatThrownBy(() -> Schemas.types(set(colours(), colours())))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("twice");
        assertThatThrownBy(() -> Schemas.types(set(a, b)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("imports itself");
        assertThatThrownBy(() -> Schemas.types(set(dangling)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("does not build");
    }

    // ---- breaks -------------------------------------------------------------------

    @Test
    void addingAMessageAFieldAnEnumOrAValueBreaksNothing() {
        assertThat(breaks(next -> {
            next.addMessageType(message("Brush", text("size", 1)));
            next.getMessageTypeBuilder(0).addField(text("finish", 5));
            next.getEnumTypeBuilder(0).addValue(
                    EnumValueDescriptorProto.newBuilder().setName("COLOUR_BLUE").setNumber(2));
            next.addEnumType(EnumDescriptorProto.newBuilder().setName("Finish")
                    .addValue(EnumValueDescriptorProto.newBuilder().setName("FINISH_UNSPECIFIED").setNumber(0)));
        })).isEmpty();
    }

    @Test
    void aMessageAnEnumAFieldOrAValueThatIsGoneIsABreak() {
        assertThat(breaks(next -> next.getMessageTypeBuilder(0).removeNestedType(0)))
                .containsExactly("message fixtures.colours.Paint.Layer is gone");
        assertThat(breaks(next -> next.getMessageTypeBuilder(0).removeField(2)))
                .containsExactly("field fixtures.colours.Paint.hex = 3 is gone");
        assertThat(breaks(next -> next.getEnumTypeBuilder(0).removeValue(1)))
                .containsExactly("enum value fixtures.colours.Colour.COLOUR_RED = 1 is gone");
        assertThat(breaks(next -> {
            next.getMessageTypeBuilder(0).removeField(1);
            next.removeEnumType(0);
        })).containsExactly("field fixtures.colours.Paint.colour = 2 is gone", "enum fixtures.colours.Colour is gone");
    }

    @Test
    void aNumberLeftReservedCountsAsKept() {
        assertThat(breaks(next -> next.getMessageTypeBuilder(0).removeField(2)
                .addReservedRange(DescriptorProto.ReservedRange.newBuilder().setStart(3).setEnd(4)))).isEmpty();
        assertThat(breaks(next -> next.getEnumTypeBuilder(0).removeValue(1)
                .addReservedRange(EnumDescriptorProto.EnumReservedRange.newBuilder().setStart(1).setEnd(1))))
                .isEmpty();
        assertThat(breaks(next -> next.getMessageTypeBuilder(0).removeField(2)
                .addReservedRange(DescriptorProto.ReservedRange.newBuilder().setStart(4).setEnd(5))))
                .containsExactly("field fixtures.colours.Paint.hex = 3 is gone");
    }

    @Test
    void aFieldWhoseNameTypeCardinalityOrOneofChangedIsABreak() {
        assertThat(breaks(next -> next.getMessageTypeBuilder(0).getFieldBuilder(0).setName("title")))
                .containsExactly("field fixtures.colours.Paint.name = 1 was renamed to title");
        assertThat(breaks(next -> next.getMessageTypeBuilder(0).getFieldBuilder(0)
                .setType(FieldDescriptorProto.Type.TYPE_BYTES)))
                .containsExactly("field fixtures.colours.Paint.name = 1 changed its type");
        assertThat(breaks(next -> next.getMessageTypeBuilder(0).getFieldBuilder(0)
                .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)))
                .containsExactly("field fixtures.colours.Paint.name = 1 changed between single, repeated and map");
        assertThat(breaks(next -> {
            next.getMessageTypeBuilder(0).addOneofDecl(OneofDescriptorProto.newBuilder().setName("code"));
            next.getMessageTypeBuilder(0).getFieldBuilder(2).setOneofIndex(0);
            next.getMessageTypeBuilder(0).getFieldBuilder(3).setOneofIndex(0);
        })).containsExactly("field fixtures.colours.Paint.hex = 3 moved into or out of a oneof",
                "field fixtures.colours.Paint.rgb = 4 moved into or out of a oneof");
    }

    @Test
    void aFieldThatNamesAnotherMessageTypeIsABreak() {
        FileDescriptorProto.Builder stored = file("fixtures/box.proto", "fixtures.box",
                message("A", text("x", 1)), message("B", text("x", 1)),
                message("Box", field("held", 1, FieldDescriptorProto.Type.TYPE_MESSAGE).setTypeName(".fixtures.box.A")));
        FileDescriptorProto.Builder next = stored.clone();
        next.getMessageTypeBuilder(2).getFieldBuilder(0).setTypeName(".fixtures.box.B");

        assertThat(Schemas.breaks(Schemas.types(set(stored)), Schemas.types(set(next))))
                .containsExactly("field fixtures.box.Box.held = 1 changed its type");
    }
}

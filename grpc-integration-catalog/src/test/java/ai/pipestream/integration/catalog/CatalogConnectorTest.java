package ai.pipestream.integration.catalog;

import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.CustomAction;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.GetConnectionRequest;
import ai.pipestream.integration.v1.GetSchemaRequest;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.ListHooksRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.UnregisterConnectorRequest;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.function.Consumer;

import static ai.pipestream.integration.catalog.CatalogFixtures.PAGE;
import static ai.pipestream.integration.catalog.CatalogFixtures.TEXT;
import static ai.pipestream.integration.catalog.CatalogFixtures.code;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluence;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluenceFile;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluenceTypes;
import static ai.pipestream.integration.catalog.CatalogFixtures.failure;
import static ai.pipestream.integration.catalog.CatalogFixtures.hook;
import static ai.pipestream.integration.catalog.CatalogFixtures.kind;
import static ai.pipestream.integration.catalog.CatalogFixtures.parseTypes;
import static ai.pipestream.integration.catalog.CatalogFixtures.reason;
import static ai.pipestream.integration.catalog.CatalogFixtures.s3;
import static ai.pipestream.integration.catalog.CatalogFixtures.set;
import static ai.pipestream.integration.catalog.CatalogFixtures.text;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/** RegisterConnector, UnregisterConnector, ListConnectors and GetSchema. */
class CatalogConnectorTest extends CatalogTestBase {

    private static RegisterConnectorRequest.Builder at(String endpoint) {
        return RegisterConnectorRequest.newBuilder().setEndpoint(endpoint);
    }

    private List<String> hookIds() {
        return catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooksList().stream()
                .map(HookRegistration::getHookId).toList();
    }

    /** The Confluence file with one change made to its messages. */
    private static FileDescriptorSet changed(Consumer<FileDescriptorProto.Builder> change) {
        FileDescriptorProto.Builder file = confluenceFile();
        change.accept(file);
        return set(file);
    }

    // ---- RegisterConnector ------------------------------------------------------

    @Test
    void registeringStoresWhatDescribeAnswersWithItsFingerprintAndTime() throws Exception {
        FakeConnector fake = connector("confluence:9095", confluence());

        ConnectorRegistration registration = catalog.registerConnector(at("confluence:9095").build())
                .getRegistration();

        assertThat(fake.calls).isEqualTo(1);
        assertThat(registration.getEndpoint()).isEqualTo("confluence:9095");
        assertThat(registration.getConnector()).isEqualTo(confluence().build());
        assertThat(registration.getSchemaFingerprint()).isEqualTo(Schemas.fingerprint(confluenceTypes()));
        assertThat(registration.getDescribedAt())
                .isEqualTo(Timestamp.newBuilder().setSeconds(clock.instant().getEpochSecond()).build());
        assertThat(catalog.listConnectors().getConnectorsList()).containsExactly(registration);
    }

    @Test
    void theRegisteredDescriptorSetIsReadableByItsFingerprint() throws Exception {
        ConnectorRegistration registration = register("confluence", confluence());

        FileDescriptorSet retained = catalog.getSchema(GetSchemaRequest.newBuilder()
                .setSchemaFingerprint(registration.getSchemaFingerprint()).build()).getTypes();

        assertThat(retained).isEqualTo(confluenceTypes());
        assertThat(code(() -> catalog.getSchema(GetSchemaRequest.newBuilder().setSchemaFingerprint("0".repeat(64))
                .build()))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(() -> catalog.getSchema(GetSchemaRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void anEndpointThatDoesNotAnswerIsUnavailable() {
        assertThat(code(() -> catalog.registerConnector(at("nobody-there").build())))
                .isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(code(() -> catalog.registerConnector(RegisterConnectorRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(catalog.listConnectors().getConnectorsList()).isEmpty();
    }

    @Test
    void theRefusalOfAConnectorThatCannotBeDescribedHoldsTheCodeAndDescriptionOfItsStatusAlone() throws Exception {
        connector("conn:9095", confluence()).failure = Status.UNAVAILABLE.withDescription("io exception")
                .withCause(new IOException("handshake timed out after 10000ms"));

        StatusRuntimeException refused = failure(() -> catalog.registerConnector(at("conn:9095").build()));

        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused.getStatus().getDescription())
                .isEqualTo("ConnectorService at conn:9095 did not describe itself: UNAVAILABLE: io exception");
    }

    @Test
    void anEndpointThatServesNoConnectorServiceIsRefused() throws Exception {
        sink("only-a-sink", s3());

        StatusRuntimeException refused = failure(() -> catalog.registerConnector(at("only-a-sink").build()));

        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(refused.getStatus().getDescription()).contains("does not serve ConnectorService");
    }

    @Test
    void aDescriptorThatBreaksTheContractIsRefusedAndNothingIsStored() throws Exception {
        List<ConnectorDescriptor.Builder> broken = List.of(
                confluence().setConnectorId(""),
                confluence().setConnectorId("conf:luence"),
                confluence().setSettingsType("fixtures.confluence.Missing"),
                confluence().setSecretsType("fixtures.confluence.Missing"),
                confluence().addKinds(kind("page", PAGE)),
                confluence().addKinds(kind("blog:post", PAGE)),
                confluence().addKinds(kind("blogpost", "")),
                confluence().addKinds(kind("blogpost", "fixtures.confluence.Missing")),
                confluence().addKinds(EntityKind.newBuilder().setKind("comment").setPayloadType(PAGE)
                        .addParentKinds("undeclared")),
                confluence().addEventTypes("fixtures.confluence.Missing"),
                confluence().addCustomActions(CustomAction.newBuilder().setCustomActionId("copy")
                        .setRequestType("fixtures.confluence.Missing")),
                confluence().addCustomActions(CustomAction.newBuilder().setCustomActionId("copy")
                        .addKinds("undeclared")),
                confluence().addCustomActions(CustomAction.newBuilder().setCustomActionId("copy"))
                        .addCustomActions(CustomAction.newBuilder().setCustomActionId("copy")),
                confluence().addHooks(hook("parse").setPhaseValue(0)),
                confluence().addHooks(hook("parse")).addHooks(hook("parse")),
                confluence().setTypes(changed(file -> file.addDependency("google/protobuf/timestamp.proto"))),
                confluence().setTypes(set(confluenceFile(), confluenceFile())));

        for (ConnectorDescriptor.Builder descriptor : broken) {
            connector("confluence", descriptor);
            assertThat(code(() -> catalog.registerConnector(at("confluence").build())))
                    .as(descriptor.build().toString())
                    .isEqualTo(Status.Code.FAILED_PRECONDITION);
        }
        assertThat(catalog.listConnectors().getConnectorsList()).isEmpty();
    }

    @Test
    void registeringAgainAtTheSameEndpointRefreshesTheDescriptor() throws Exception {
        register("confluence", confluence());
        clock.tick();

        ConnectorRegistration refreshed = register("confluence", confluence().setVersion("2"));

        assertThat(refreshed.getConnector().getVersion()).isEqualTo("2");
        assertThat(refreshed.getDescribedAt().getSeconds()).isEqualTo(clock.instant().getEpochSecond());
        assertThat(catalog.listConnectors().getConnectorsList()).containsExactly(refreshed);
    }

    @Test
    void anotherEndpointForARegisteredConnectorNeedsReplace() throws Exception {
        ConnectorRegistration first = register("confluence-a", confluence());
        connector("confluence-b", confluence());

        StatusRuntimeException refused = failure(() -> catalog.registerConnector(at("confluence-b").build()));
        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.ALREADY_EXISTS);
        assertThat(reason(refused)).isEqualTo("CONNECTOR_EXISTS");
        assertThat(catalog.listConnectors().getConnectorsList()).containsExactly(first);

        ConnectorRegistration moved = catalog.registerConnector(at("confluence-b").setReplace(true).build())
                .getRegistration();
        assertThat(moved.getEndpoint()).isEqualTo("confluence-b");
        assertThat(catalog.listConnectors().getConnectorsList()).containsExactly(moved);
    }

    @Test
    void aRefreshThatBreaksTheStoredTypesNeedsAllowBreaking() throws Exception {
        ConnectorRegistration first = register("confluence", confluence());
        FileDescriptorSet without = changed(file -> file.getMessageTypeBuilder(3).removeField(1));
        connector("confluence", confluence().setTypes(without));

        StatusRuntimeException refused = failure(() -> catalog.registerConnector(at("confluence").build()));
        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(reason(refused)).isEqualTo("SCHEMA_INCOMPATIBLE");
        assertThat(refused.getStatus().getDescription()).contains("fixtures.confluence.Page.body = 2 is gone");
        assertThat(catalog.listConnectors().getConnectorsList()).containsExactly(first);

        ConnectorRegistration broken = catalog.registerConnector(at("confluence").setAllowBreaking(true).build())
                .getRegistration();
        assertThat(broken.getSchemaFingerprint()).isEqualTo(Schemas.fingerprint(without))
                .isNotEqualTo(first.getSchemaFingerprint());
        assertThat(catalog.getSchema(GetSchemaRequest.newBuilder()
                .setSchemaFingerprint(first.getSchemaFingerprint()).build()).getTypes())
                .isEqualTo(confluenceTypes());
        assertThat(catalog.getSchema(GetSchemaRequest.newBuilder()
                .setSchemaFingerprint(broken.getSchemaFingerprint()).build()).getTypes()).isEqualTo(without);
    }

    @Test
    void aRefreshThatDropsAKindOrChangesATypeNameIsBreaking() throws Exception {
        register("confluence", confluence().addKinds(kind("blogpost", PAGE)));

        connector("confluence", confluence());
        StatusRuntimeException dropped = failure(() -> catalog.registerConnector(at("confluence").build()));
        connector("confluence", confluence().addKinds(kind("blogpost", CatalogFixtures.SETTINGS)));
        StatusRuntimeException retyped = failure(() -> catalog.registerConnector(at("confluence").build()));
        connector("confluence", confluence().addKinds(kind("blogpost", PAGE)).setSecretsType(""));
        StatusRuntimeException unsecret = failure(() -> catalog.registerConnector(at("confluence").build()));

        assertThat(reason(dropped)).isEqualTo("SCHEMA_INCOMPATIBLE");
        assertThat(dropped.getStatus().getDescription()).contains("kind blogpost is gone");
        assertThat(reason(retyped)).isEqualTo("SCHEMA_INCOMPATIBLE");
        assertThat(retyped.getStatus().getDescription()).contains("kind blogpost changed its payload_type");
        assertThat(reason(unsecret)).isEqualTo("SCHEMA_INCOMPATIBLE");
        assertThat(unsecret.getStatus().getDescription()).contains("secrets_type changed");
    }

    @Test
    void aRefreshThatOnlyAddsIsCompatible() throws Exception {
        register("confluence", confluence());
        FileDescriptorSet more = changed(file -> {
            file.getMessageTypeBuilder(3).addField(text("excerpt", 3));
            file.addMessageType(CatalogFixtures.message("Comment", text("body", 1)));
        });

        ConnectorRegistration refreshed = register("confluence",
                confluence().setTypes(more).addKinds(kind("comment", "fixtures.confluence.Comment")));

        assertThat(refreshed.getSchemaFingerprint()).isEqualTo(Schemas.fingerprint(more));
        assertThat(refreshed.getConnector().getKindsCount()).isEqualTo(2);
    }

    @Test
    void aConnectorCannotTakeTheIdOfASinkAHookOrATransform() throws Exception {
        registerSink("s3", s3());
        catalog.registerHook(RegisterHookRequest.newBuilder().setHook(hook("parse")).build());

        connector("confluence", confluence().setConnectorId("s3"));
        assertThat(code(() -> catalog.registerConnector(at("confluence").build())))
                .isEqualTo(Status.Code.ALREADY_EXISTS);
        connector("confluence", confluence().setConnectorId("parse"));
        assertThat(code(() -> catalog.registerConnector(at("confluence").build())))
                .isEqualTo(Status.Code.ALREADY_EXISTS);
        assertThat(catalog.listConnectors().getConnectorsList()).isEmpty();
    }

    // ---- Declared hooks ----------------------------------------------------------

    @Test
    void declaredHooksAreRegisteredAtTheConnectorsEndpointWhenTheyNameNone() throws Exception {
        register("confluence:9095", confluence()
                .addHooks(hook("confluence.parse").clearEndpoint().addEmits(kind("text", PAGE)))
                .addHooks(hook("confluence.scan").setEndpoint("scanner:9100")));

        List<HookRegistration> hooks = catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooksList();

        assertThat(hooks).extracting(HookRegistration::getHookId, HookRegistration::getEndpoint)
                .containsExactly(tuple("confluence.parse", "confluence:9095"),
                        tuple("confluence.scan", "scanner:9100"));
    }

    @Test
    void aDeclaredHookWithoutAnEndpointFollowsItsConnectorToANewEndpoint() throws Exception {
        register("confluence-a", confluence().addHooks(hook("confluence.parse").clearEndpoint()));
        connector("confluence-b", confluence().addHooks(hook("confluence.parse").clearEndpoint()));

        catalog.registerConnector(at("confluence-b").setReplace(true).build());

        assertThat(catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooksList())
                .extracting(HookRegistration::getHookId, HookRegistration::getEndpoint)
                .containsExactly(tuple("confluence.parse", "confluence-b"));
    }

    @Test
    void aRefreshReplacesTheDeclaredHooksAndDropsTheOnesNoLongerDeclared() throws Exception {
        register("confluence", confluence().addHooks(hook("confluence.parse")).addHooks(hook("confluence.scan")));

        register("confluence", confluence().addHooks(hook("confluence.scan").setVersion("2"))
                .addHooks(hook("confluence.ocr")));

        List<HookRegistration> hooks = catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooksList();
        assertThat(hooks).extracting(HookRegistration::getHookId)
                .containsExactly("confluence.ocr", "confluence.scan");
        assertThat(hooks.get(1).getVersion()).isEqualTo("2");
        assertThat(code(() -> catalog.registerHook(RegisterHookRequest.newBuilder()
                .setHook(hook("confluence.parse")).build()))).isEqualTo(Status.Code.OK);
    }

    @Test
    void aDeclaredHookWhoseIdIsTakenRefusesTheWholeRegistration() throws Exception {
        catalog.registerHook(RegisterHookRequest.newBuilder().setHook(hook("parse").setVersion("mine")).build());
        connector("confluence", confluence().addHooks(hook("confluence.scan")).addHooks(hook("parse")));

        assertThat(code(() -> catalog.registerConnector(at("confluence").build())))
                .isEqualTo(Status.Code.ALREADY_EXISTS);

        assertThat(catalog.listConnectors().getConnectorsList()).isEmpty();
        assertThat(hookIds()).containsExactly("parse");
        assertThat(code(() -> register("other", confluence().setConnectorId("confluence.scan"))))
                .isEqualTo(Status.Code.OK);
    }

    @Test
    void aDeclaredHookMayEmitAKindOfItsOwnTypesOrOfTheConnectors() throws Exception {
        register("confluence", confluence()
                .addHooks(hook("confluence.parse").addEmits(kind("text", TEXT)).setTypes(parseTypes()))
                .addHooks(hook("confluence.copy").addEmits(kind("copy", PAGE))));
        String parseFingerprint = Schemas.fingerprint(parseTypes());

        assertThat(catalog.getSchema(GetSchemaRequest.newBuilder().setSchemaFingerprint(parseFingerprint).build())
                .getTypes()).isEqualTo(parseTypes());
        connector("broken", confluence().setConnectorId("broken")
                .addHooks(hook("broken.parse").addEmits(kind("text", TEXT))));
        assertThat(code(() -> catalog.registerConnector(at("broken").build())))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
    }

    // ---- UnregisterConnector, ListConnectors ---------------------------------------

    @Test
    void unregisteringRemovesTheConnectorAndItsDeclaredHooksAndKeepsItsConnections() throws Exception {
        register("confluence", confluence().addHooks(hook("confluence.parse")));
        catalog.registerHook(RegisterHookRequest.newBuilder()
                .setHook(hook("ocr").setConnectorId("confluence")).build());
        connect("c1");

        String removed = catalog.unregisterConnector(UnregisterConnectorRequest.newBuilder()
                .setConnectorId("confluence").build()).getConnectorId();

        assertThat(removed).isEqualTo("confluence");
        assertThat(catalog.listConnectors().getConnectorsList()).isEmpty();
        assertThat(hookIds()).containsExactly("ocr");
        assertThat(catalog.getConnection(GetConnectionRequest.newBuilder()
                .setConnectionId("c1").build()).getConnection().getConnectorId()).isEqualTo("confluence");
        assertThat(code(() -> catalog.unregisterConnector(UnregisterConnectorRequest.newBuilder()
                .setConnectorId("confluence").build()))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(() -> registerSink("s3", s3().setSinkId("confluence")))).isEqualTo(Status.Code.OK);
    }

    @Test
    void connectorsAreListedInIdOrder() throws Exception {
        register("b", confluence().setConnectorId("microsoft"));
        register("a", confluence().setConnectorId("confluence"));
        register("c", confluence().setConnectorId("Zendesk"));

        assertThat(catalog.listConnectors().getConnectorsList())
                .extracting(registration -> registration.getConnector().getConnectorId())
                .containsExactly("Zendesk", "confluence", "microsoft");
    }

    @Test
    void aRetypedFieldIsABreakAndAFieldLeftReservedIsNot() throws Exception {
        register("confluence", confluence());
        FileDescriptorSet reserved = changed(file -> file.getMessageTypeBuilder(3).removeField(1)
                .addReservedRange(DescriptorProto.ReservedRange.newBuilder()
                        .setStart(2).setEnd(3)));
        FileDescriptorSet retyped = changed(file -> file.getMessageTypeBuilder(3).getFieldBuilder(1)
                .setType(FieldDescriptorProto.Type.TYPE_BYTES));

        StatusRuntimeException refused = failure(() -> register("confluence", confluence().setTypes(retyped)));
        assertThat(reason(refused)).isEqualTo("SCHEMA_INCOMPATIBLE");
        assertThat(refused.getStatus().getDescription()).contains("changed its type");
        assertThat(code(() -> register("confluence", confluence().setTypes(reserved)))).isEqualTo(Status.Code.OK);
    }
}

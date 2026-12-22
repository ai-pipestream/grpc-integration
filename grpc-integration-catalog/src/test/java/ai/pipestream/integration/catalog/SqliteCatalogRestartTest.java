package ai.pipestream.integration.catalog;

import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.GetConnectionRequest;
import ai.pipestream.integration.v1.GetSchemaRequest;
import ai.pipestream.integration.v1.GetTransformRequest;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.ListHooksRequest;
import ai.pipestream.integration.v1.ListSinkBindingsRequest;
import ai.pipestream.integration.v1.Mapping;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.PutTransformRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.Transform;
import io.grpc.Status;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;

import static ai.pipestream.integration.catalog.CatalogFixtures.PAGE;
import static ai.pipestream.integration.catalog.CatalogFixtures.TEXT;
import static ai.pipestream.integration.catalog.CatalogFixtures.code;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluence;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluenceTypes;
import static ai.pipestream.integration.catalog.CatalogFixtures.hook;
import static ai.pipestream.integration.catalog.CatalogFixtures.kind;
import static ai.pipestream.integration.catalog.CatalogFixtures.parseTypes;
import static ai.pipestream.integration.catalog.CatalogFixtures.read;
import static ai.pipestream.integration.catalog.CatalogFixtures.s3;
import static ai.pipestream.integration.catalog.CatalogFixtures.sinkSecrets;
import static ai.pipestream.integration.catalog.CatalogFixtures.sinkSettings;
import static ai.pipestream.integration.catalog.CatalogFixtures.sinkTypes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A catalog kept in SQLite, closed and opened again. */
class SqliteCatalogRestartTest extends CatalogTestBase {

    @TempDir
    Path directory;

    private String url() {
        return "jdbc:sqlite:" + directory.resolve("catalog.db");
    }

    @Override
    CatalogStore openStore() throws Exception {
        return SqliteCatalogStore.open(url());
    }

    private void restart() throws Exception {
        catalog.close();
        store = openStore();
        catalog = build(store);
    }

    @Test
    void everythingStoredIsThereAfterARestart() throws Exception {
        register("confluence", confluence().addHooks(hook("confluence.parse")));
        registerSink("s3", s3());
        Connection connection = connect("c1");
        SinkBinding binding = catalog.putSinkBinding(PutSinkBindingRequest.newBuilder()
                .setBinding(SinkBinding.newBuilder().setBindingId("b").setSinkId("s3").setConnectionId("c1")
                        .setSettings(sinkSettings("bucket"))
                        .setSecrets(sinkSecrets(Map.of("secret_key", "SK")))).build()).getBinding();
        Transform transform = catalog.putTransform(PutTransformRequest.newBuilder()
                .setTransform(Transform.newBuilder().setTransformId("page-to-text").setMapping(Mapping.newBuilder()
                        .setSourceType(PAGE).setOutputKind(kind("text", TEXT)).setId("source.title")
                        .setTypes(parseTypes()))).build()).getTransform();
        var connectors = catalog.listConnectors();
        var sinks = catalog.listSinks();

        restart();

        assertThat(catalog.listConnectors()).isEqualTo(connectors);
        assertThat(catalog.listSinks()).isEqualTo(sinks);
        assertThat(catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooksList())
                .extracting(HookRegistration::getHookId).containsExactly("confluence.parse");
        assertThat(catalog.getConnection(GetConnectionRequest.newBuilder().setConnectionId("c1").build())
                .getConnection()).isEqualTo(connection);
        assertThat(catalog.listSinkBindings(ListSinkBindingsRequest.getDefaultInstance()).getBindingsList())
                .containsExactly(binding);
        assertThat(catalog.getTransform(GetTransformRequest.newBuilder().setTransformId("page-to-text")
                .setFingerprint(transform.getFingerprint()).build()).getTransform()).isEqualTo(transform);
        assertThat(catalog.getSchema(GetSchemaRequest.newBuilder()
                .setSchemaFingerprint(connectors.getConnectors(0).getSchemaFingerprint()).build()).getTypes())
                .isEqualTo(confluenceTypes());
        assertThat(read(confluenceTypes(), storedSecrets("c1"), "token")).isEqualTo("token-of-c1");
        assertThat(read(sinkTypes(), catalog.bindingSecrets("b"), "secret_key")).isEqualTo("SK");
        assertThat(code(() -> register("other", confluence().setConnectorId("s3"))))
                .isEqualTo(Status.Code.ALREADY_EXISTS);
    }

    @Test
    void aCallThatIsRefusedLeavesNothingBehindAfterARestart() throws Exception {
        catalog.registerHook(ai.pipestream.integration.v1.RegisterHookRequest.newBuilder()
                .setHook(hook("parse")).build());
        connector("confluence", confluence().addHooks(hook("confluence.scan")).addHooks(hook("parse")));
        assertThat(code(() -> catalog.registerConnector(RegisterConnectorRequest.newBuilder()
                .setEndpoint("confluence").build()))).isEqualTo(Status.Code.ALREADY_EXISTS);

        restart();

        assertThat(catalog.listConnectors().getConnectorsList()).isEmpty();
        assertThat(catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooksList())
                .extracting(HookRegistration::getHookId).containsExactly("parse");
        assertThat(code(() -> catalog.getSchema(GetSchemaRequest.newBuilder()
                .setSchemaFingerprint(Schemas.fingerprint(confluenceTypes())).build())))
                .isEqualTo(Status.Code.NOT_FOUND);
    }

    @Test
    void theDatabaseFileHoldsNoSecretInTheClear() throws Exception {
        register("confluence", confluence());
        connect("c1");
        catalog.close();

        String file = new String(Files.readAllBytes(directory.resolve("catalog.db")), StandardCharsets.ISO_8859_1);
        Path wal = directory.resolve("catalog.db-wal");
        String log = Files.exists(wal) ? new String(Files.readAllBytes(wal), StandardCharsets.ISO_8859_1) : "";

        assertThat(file).contains("https://c1.example").doesNotContain("token-of-c1");
        assertThat(log).doesNotContain("token-of-c1");
        store = openStore();
        catalog = build(store);
    }

    @Test
    void secretsSealedUnderAnotherKeyDoNotOpen() throws Exception {
        register("confluence", confluence());
        connect("c1");
        catalog.close();
        byte[] other = new byte[32];
        other[0] = 1;

        try (Catalog reopened = Catalog.builder().jdbc(url())
                .seal(AesGcmSeal.fromBase64(Base64.getEncoder().encodeToString(other)))
                .ledger(LedgerPositions.over(ledgerChannel)).endpoints(this::channel)
                .transformCompiler(compiler).build()) {
            assertThat(reopened.getConnection(GetConnectionRequest.newBuilder().setConnectionId("c1").build())
                    .getConnection().getStoredSecretsList()).containsExactly("token");
            assertThatThrownBy(() -> reopened.context("c1")).isInstanceOf(IllegalStateException.class);
        }
        store = openStore();
        catalog = build(store);
    }

    @Test
    void aCatalogNeedsASealALedgerEndpointsAndATransformCompiler() {
        assertThatThrownBy(() -> Catalog.builder().ledger(LedgerPositions.over(ledgerChannel)).build())
                .isInstanceOf(NullPointerException.class).hasMessageContaining("secret seal");
        assertThatThrownBy(() -> Catalog.builder().seal(AesGcmSeal.fromBase64(KEY)).build())
                .isInstanceOf(NullPointerException.class).hasMessageContaining("ledger");
        assertThatThrownBy(() -> Catalog.builder().seal(AesGcmSeal.fromBase64(KEY))
                .ledger(LedgerPositions.over(ledgerChannel)).build())
                .isInstanceOf(NullPointerException.class).hasMessageContaining("endpoints");
        assertThatThrownBy(() -> Catalog.builder().seal(AesGcmSeal.fromBase64(KEY))
                .ledger(LedgerPositions.over(ledgerChannel)).endpoints(this::channel).build())
                .isInstanceOf(NullPointerException.class).hasMessageContaining("transform compiler");
    }
}

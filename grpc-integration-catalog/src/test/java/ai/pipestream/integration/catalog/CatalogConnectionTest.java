package ai.pipestream.integration.catalog;

import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectionStatus;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DeleteConnectionRequest;
import ai.pipestream.integration.v1.GetConnectionRequest;
import ai.pipestream.integration.v1.ListConnectionsRequest;
import ai.pipestream.integration.v1.ListConnectionsResponse;
import ai.pipestream.integration.v1.UnregisterConnectorRequest;
import ai.pipestream.integration.v1.UpdateConnectionRequest;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.FieldMask;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static ai.pipestream.integration.catalog.CatalogFixtures.SECRETS;
import static ai.pipestream.integration.catalog.CatalogFixtures.SETTINGS;
import static ai.pipestream.integration.catalog.CatalogFixtures.code;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluence;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluenceFile;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluenceTypes;
import static ai.pipestream.integration.catalog.CatalogFixtures.message;
import static ai.pipestream.integration.catalog.CatalogFixtures.pack;
import static ai.pipestream.integration.catalog.CatalogFixtures.read;
import static ai.pipestream.integration.catalog.CatalogFixtures.secrets;
import static ai.pipestream.integration.catalog.CatalogFixtures.set;
import static ai.pipestream.integration.catalog.CatalogFixtures.settings;
import static ai.pipestream.integration.catalog.CatalogFixtures.sinkSettings;
import static ai.pipestream.integration.catalog.CatalogFixtures.text;
import static org.assertj.core.api.Assertions.assertThat;

/** CreateConnection, GetConnection, ListConnections, UpdateConnection and DeleteConnection. */
class CatalogConnectionTest extends CatalogTestBase {

    @BeforeEach
    void registerConfluence() throws Exception {
        register("confluence", confluence());
    }

    private static Connection.Builder row(String id) {
        return Connection.newBuilder().setConnectionId(id).setConnectorId("confluence")
                .setSettings(settings("https://" + id + ".example"));
    }

    private Connection create(Connection.Builder connection) {
        return catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(connection).build())
                .getConnection();
    }

    private Status.Code createCode(Connection.Builder connection) {
        return code(() -> create(connection));
    }

    private Connection get(String id) {
        return catalog.getConnection(GetConnectionRequest.newBuilder().setConnectionId(id).build()).getConnection();
    }

    private Connection update(Connection.Builder connection, List<String> clear, String... paths) {
        return catalog.updateConnection(UpdateConnectionRequest.newBuilder()
                .setConnection(connection)
                .setUpdateMask(FieldMask.newBuilder().addAllPaths(List.of(paths)))
                .addAllClearSecrets(clear).build()).getConnection();
    }

    private Timestamp nowStamp() {
        return Timestamp.newBuilder().setSeconds(clock.instant().getEpochSecond()).build();
    }

    // ---- CreateConnection ---------------------------------------------------------

    @Test
    void aCreatedConnectionIsStoredWithoutItsSecretsAndNamesTheOnesItHolds() {
        Connection sent = row("c1").setDisplayName("Docs")
                .setSecrets(secrets(Map.of("token", "tok-1")))
                .addStoredSecrets("made-up").setStatus(ConnectionStatus.CONNECTION_STATUS_READY)
                .setLastError("made up").build();

        Connection stored = create(sent.toBuilder());

        assertThat(stored).isEqualTo(Connection.newBuilder()
                .setConnectionId("c1").setConnectorId("confluence").setDisplayName("Docs")
                .setSettings(settings("https://c1.example"))
                .addStoredSecrets("token")
                .setCreatedAt(nowStamp()).setUpdatedAt(nowStamp()).build());
        assertThat(get("c1")).isEqualTo(stored);
    }

    @Test
    void aConnectionWithoutAnIdGetsOne() {
        Connection stored = create(row(""));

        assertThat(stored.getConnectionId()).isNotEmpty().doesNotContain(":");
        assertThat(get(stored.getConnectionId())).isEqualTo(stored);
        assertThat(stored.getStoredSecretsList()).isEmpty();
    }

    @Test
    void aConnectionNeedsAFreeIdARegisteredConnectorAndTypedSettingsAndSecrets() throws Exception {
        create(row("taken"));
        register("plain", confluence().setConnectorId("plain").setSettingsType("").setSecretsType(""));

        assertThat(createCode(row("taken"))).isEqualTo(Status.Code.ALREADY_EXISTS);
        assertThat(createCode(row("c:1"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(createCode(row("c1").clearConnectorId())).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(createCode(row("c1").setConnectorId("unknown"))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(createCode(row("c1").setSettings(sinkSettings("wrong-type"))))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(createCode(row("c1").setSecrets(settings("https://not-secrets.example"))))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(createCode(row("c1").setSettings(settings("x").toBuilder()
                .setValue(ByteString.copyFrom(new byte[] {(byte) 0x9A, 0x06, 0x01, 0x78})))))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(createCode(row("c1").setSettings(settings("x").toBuilder()
                .setValue(ByteString.copyFrom(new byte[] {0x0A, 0x7F}))))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(createCode(row("c1").setConnectorId("plain"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(createCode(row("c1").setConnectorId("plain").clearSettings()
                .setSecrets(secrets(Map.of("token", "t"))))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(createCode(row("c1").setConnectorId("plain").clearSettings())).isEqualTo(Status.Code.OK);
        assertThat(catalog.listConnections(ListConnectionsRequest.getDefaultInstance()).getConnectionsList())
                .extracting(Connection::getConnectionId).containsExactly("c1", "taken");
    }

    @Test
    void anUnknownFieldInsideANestedSettingsMessageIsRefused() {
        Any nested = settings("x").toBuilder()
                .setValue(ByteString.copyFrom(new byte[] {0x12, 0x04, (byte) 0x9A, 0x06, 0x01, 0x78})).build();

        assertThat(createCode(row("c1").setSettings(nested))).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void connectionSecretsAreSealedInTheStoreAndReachOnlyTheConnectorContext() {
        create(row("c1").setSecrets(secrets(Map.of("token", "a-very-secret-token"))));

        byte[] sealed = store.get("secret", "connection:c1");
        assertThat(new String(sealed, StandardCharsets.ISO_8859_1)).doesNotContain("a-very-secret-token");
        assertThat(new String(store.get("connection", "c1"), StandardCharsets.ISO_8859_1))
                .doesNotContain("a-very-secret-token");
        assertThat(get("c1").hasSecrets()).isFalse();
        assertThat(catalog.listConnections(ListConnectionsRequest.getDefaultInstance()).getConnections(0)
                .hasSecrets()).isFalse();

        ConnectionContext context = catalog.context("c1");
        assertThat(context.getConnectionId()).isEqualTo("c1");
        assertThat(context.getSettings()).isEqualTo(settings("https://c1.example"));
        assertThat(Typed.name(context.getSecrets())).isEqualTo(SECRETS);
        assertThat(read(confluenceTypes(), context.getSecrets(), "token")).isEqualTo("a-very-secret-token");
        assertThat(code(() -> catalog.context("unknown"))).isEqualTo(Status.Code.NOT_FOUND);
    }

    // ---- GetConnection, ListConnections -------------------------------------------

    @Test
    void connectionsAreListedByIdForOneConnectorOrForAll() throws Exception {
        register("microsoft", confluence().setConnectorId("microsoft"));
        create(row("b"));
        create(row("a").setConnectorId("microsoft"));
        create(row("c"));
        create(row("d").setConnectorId("microsoft"));

        List<String> seen = new ArrayList<>();
        List<Integer> sizes = new ArrayList<>();
        String token = "";
        do {
            ListConnectionsResponse page = catalog.listConnections(ListConnectionsRequest.newBuilder()
                    .setPageSize(2).setPageToken(token).build());
            page.getConnectionsList().forEach(connection -> seen.add(connection.getConnectionId()));
            sizes.add(page.getConnectionsCount());
            token = page.getNextPageToken();
        } while (!token.isEmpty());

        assertThat(seen).containsExactly("a", "b", "c", "d");
        assertThat(sizes).containsExactly(2, 2);
        assertThat(catalog.listConnections(ListConnectionsRequest.newBuilder().setConnectorId("microsoft").build())
                .getConnectionsList()).extracting(Connection::getConnectionId).containsExactly("a", "d");
        assertThat(code(() -> get("unknown"))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(() -> get(""))).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    // ---- UpdateConnection ---------------------------------------------------------

    @Test
    void onlyTheMaskedFieldsChange() {
        Connection created = create(row("c1").setDisplayName("Docs"));
        clock.tick();

        Connection renamed = update(row("c1").setDisplayName("Wiki").setSettings(settings("https://ignored")),
                List.of(), "display_name");

        assertThat(renamed).isEqualTo(created.toBuilder().setDisplayName("Wiki").setUpdatedAt(nowStamp()).build());

        Connection moved = update(row("c1").setDisplayName("ignored").setSettings(settings("https://new.example")),
                List.of(), "settings");
        assertThat(moved.getDisplayName()).isEqualTo("Wiki");
        assertThat(moved.getSettings()).isEqualTo(settings("https://new.example"));
        assertThat(get("c1")).isEqualTo(moved);
    }

    @Test
    void aPathIntoTheSettingsChangesThatFieldAlone() {
        create(row("c1").setSettings(pack(confluenceTypes(), SETTINGS, Map.of(
                "base_url", "https://c1.example",
                "limits", Map.of("max_pages", 10, "max_bytes", 500L),
                "spaces", List.of("DOCS", "ENG")))));

        Connection nested = update(row("c1").setSettings(pack(confluenceTypes(), SETTINGS, Map.of(
                "base_url", "https://ignored.example", "limits", Map.of("max_pages", 99)))),
                List.of(), "settings.limits.max_pages");
        assertThat(nested.getSettings()).isEqualTo(pack(confluenceTypes(), SETTINGS, Map.of(
                "base_url", "https://c1.example",
                "limits", Map.of("max_pages", 99, "max_bytes", 500L),
                "spaces", List.of("DOCS", "ENG"))));

        Connection replaced = update(row("c1").setSettings(pack(confluenceTypes(), SETTINGS, Map.of(
                "spaces", List.of("OPS")))), List.of(), "settings.spaces", "settings.base_url");
        assertThat(replaced.getSettings()).isEqualTo(pack(confluenceTypes(), SETTINGS, Map.of(
                "limits", Map.of("max_pages", 99, "max_bytes", 500L),
                "spaces", List.of("OPS"))));

        Connection cleared = update(row("c1").clearSettings(), List.of(), "settings");
        assertThat(cleared.hasSettings()).isFalse();
    }

    @Test
    void aMaskMayNotNameSecretsTheConnectorOutputFieldsOrUnknownFields() {
        Connection created = create(row("c1"));

        for (String path : List.of("secrets", "secrets.token", "connector_id", "connection_id", "status",
                "stored_secrets", "created_at", "no_such_field", "settings.no_such_field",
                "settings.limits.no_such_field")) {
            assertThat(code(() -> update(row("c1"), List.of(), path))).as(path)
                    .isEqualTo(Status.Code.INVALID_ARGUMENT);
        }
        assertThat(code(() -> update(row("unknown"), List.of(), "display_name"))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(() -> update(row(""), List.of(), "display_name"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> update(row("c1").setSettings(sinkSettings("wrong")), List.of(), "settings")))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> update(row("c1").setSettings(sinkSettings("wrong")), List.of(),
                "settings.base_url"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(get("c1")).isEqualTo(created);
    }

    @Test
    void secretsSentAreStoredSecretsNotSentAreKeptAndSecretsNamedAreRemoved() {
        create(row("c1").setSecrets(secrets(Map.of("token", "tok-1", "client_secret", "cs-1"))));

        Connection rotated = update(row("c1").setSecrets(secrets(Map.of("token", "tok-2"))), List.of());
        assertThat(rotated.getStoredSecretsList()).containsExactly("token", "client_secret");
        assertThat(read(confluenceTypes(), storedSecrets("c1"), "token")).isEqualTo("tok-2");
        assertThat(read(confluenceTypes(), storedSecrets("c1"), "client_secret")).isEqualTo("cs-1");

        Connection renamed = update(row("c1").setDisplayName("Docs"), List.of(), "display_name");
        assertThat(renamed.getStoredSecretsList()).containsExactly("token", "client_secret");
        assertThat(read(confluenceTypes(), storedSecrets("c1"), "token")).isEqualTo("tok-2");

        Connection cleared = update(row("c1"), List.of("client_secret"));
        assertThat(cleared.getStoredSecretsList()).containsExactly("token");
        assertThat(read(confluenceTypes(), storedSecrets("c1"), "client_secret")).isEqualTo("");

        assertThat(code(() -> update(row("c1"), List.of("no_such_secret")))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> update(row("c1").setSecrets(secrets(Map.of("token", "t"))), List.of("token"))))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);

        Connection none = update(row("c1"), List.of("token"));
        assertThat(none.getStoredSecretsList()).isEmpty();
        assertThat(catalog.context("c1").hasSecrets()).isFalse();
        assertThat(store.get("secret", "connection:c1")).isNull();
    }

    @Test
    void settingsAndSecretsOfAnUnregisteredConnectorCannotChangeButTheNameCan() {
        create(row("c1").setSecrets(secrets(Map.of("token", "tok-1"))));
        catalog.unregisterConnector(UnregisterConnectorRequest.newBuilder().setConnectorId("confluence").build());

        assertThat(update(row("c1").setDisplayName("Docs"), List.of(), "display_name").getDisplayName())
                .isEqualTo("Docs");
        assertThat(code(() -> update(row("c1"), List.of(), "settings")))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(code(() -> update(row("c1"), List.of("token")))).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(read(confluenceTypes(), storedSecrets("c1"), "token")).isEqualTo("tok-1");
    }

    @Test
    void secretsOfATypeTheConnectorNoLongerUsesAreNotCarriedIntoTheNewType() throws Exception {
        create(row("c1").setSecrets(secrets(Map.of("token", "tok-1"))));
        FileDescriptorSet retyped = set(confluenceFile().addMessageType(message("Keys", text("api_key", 1))));
        connector("confluence", confluence().setTypes(retyped).setSecretsType("fixtures.confluence.Keys"));
        catalog.registerConnector(ai.pipestream.integration.v1.RegisterConnectorRequest.newBuilder()
                .setEndpoint("confluence").setAllowBreaking(true).build());

        Connection updated = update(row("c1").setSecrets(
                pack(retyped, "fixtures.confluence.Keys", Map.of("api_key", "key-1"))), List.of());

        assertThat(updated.getStoredSecretsList()).containsExactly("api_key");
        assertThat(Typed.name(storedSecrets("c1"))).isEqualTo("fixtures.confluence.Keys");
        assertThat(read(retyped, storedSecrets("c1"), "api_key")).isEqualTo("key-1");
    }

    // ---- DeleteConnection, probes ----------------------------------------------------

    @Test
    void deletingAConnectionRemovesItsRowAndItsSecrets() {
        create(row("c1").setSecrets(secrets(Map.of("token", "tok-1"))));

        String removed = catalog.deleteConnection(DeleteConnectionRequest.newBuilder().setConnectionId("c1")
                .build()).getConnectionId();

        assertThat(removed).isEqualTo("c1");
        assertThat(code(() -> get("c1"))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(store.get("secret", "connection:c1")).isNull();
        assertThat(code(() -> catalog.deleteConnection(DeleteConnectionRequest.newBuilder().setConnectionId("c1")
                .build()))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(create(row("c1")).getStoredSecretsList()).isEmpty();
    }

    @Test
    void aProbeResultIsKeptOnTheRow() {
        Connection created = create(row("c1"));
        assertThat(created.getStatus()).isEqualTo(ConnectionStatus.CONNECTION_STATUS_UNSPECIFIED);
        assertThat(created.hasLastTestedAt()).isFalse();
        clock.tick();

        Connection failed = catalog.recordProbe("c1", "401 from the site");
        assertThat(failed.getStatus()).isEqualTo(ConnectionStatus.CONNECTION_STATUS_ERROR);
        assertThat(failed.getLastError()).isEqualTo("401 from the site");
        assertThat(failed.getLastTestedAt()).isEqualTo(nowStamp());
        assertThat(failed.getUpdatedAt()).isEqualTo(nowStamp());
        assertThat(failed.getCreatedAt()).isEqualTo(created.getCreatedAt());

        Connection ready = catalog.recordProbe("c1", "");
        assertThat(ready.getStatus()).isEqualTo(ConnectionStatus.CONNECTION_STATUS_READY);
        assertThat(ready.getLastError()).isEmpty();
        assertThat(get("c1")).isEqualTo(ready);
        assertThat(code(() -> catalog.recordProbe("unknown", ""))).isEqualTo(Status.Code.NOT_FOUND);
    }
}

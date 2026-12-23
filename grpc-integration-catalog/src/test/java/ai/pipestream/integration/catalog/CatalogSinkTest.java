package ai.pipestream.integration.catalog;

import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.DeleteConnectionRequest;
import ai.pipestream.integration.v1.DeleteSinkBindingRequest;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.ListSinkBindingsRequest;
import ai.pipestream.integration.v1.ListSinkBindingsResponse;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.RefreshAccessRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkRegistration;
import ai.pipestream.integration.v1.TakePositionRequest;
import ai.pipestream.integration.v1.UnregisterSinkRequest;
import com.google.protobuf.Any;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static ai.pipestream.integration.catalog.CatalogFixtures.SINK_SECRETS;
import static ai.pipestream.integration.catalog.CatalogFixtures.code;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluence;
import static ai.pipestream.integration.catalog.CatalogFixtures.failure;
import static ai.pipestream.integration.catalog.CatalogFixtures.read;
import static ai.pipestream.integration.catalog.CatalogFixtures.s3;
import static ai.pipestream.integration.catalog.CatalogFixtures.settings;
import static ai.pipestream.integration.catalog.CatalogFixtures.sinkSecrets;
import static ai.pipestream.integration.catalog.CatalogFixtures.sinkSettings;
import static ai.pipestream.integration.catalog.CatalogFixtures.sinkTypes;
import static org.assertj.core.api.Assertions.assertThat;

/** RegisterSink, UnregisterSink, ListSinks and the sink binding calls. */
class CatalogSinkTest extends CatalogTestBase {

    private static SinkBinding.Builder binding(String id) {
        return SinkBinding.newBuilder().setBindingId(id).setSinkId("s3").setSettings(sinkSettings("bucket-" + id));
    }

    private SinkBinding put(SinkBinding.Builder binding, String... clear) {
        return catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(binding)
                .addAllClearSecrets(List.of(clear)).build()).getBinding();
    }

    private Status.Code putCode(SinkBinding.Builder binding, String... clear) {
        return code(() -> put(binding, clear));
    }

    private List<String> ids(String connectionId) {
        return catalog.listSinkBindings(ListSinkBindingsRequest.newBuilder().setConnectionId(connectionId).build())
                .getBindingsList().stream().map(SinkBinding::getBindingId).toList();
    }

    private long ledgerPosition() {
        return LedgerWriteServiceGrpc.newBlockingStub(ledgerChannel)
                .takePosition(TakePositionRequest.getDefaultInstance()).getPosition();
    }

    private static EntityRef ref(String connectionId, String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("confluence").setConnectionId(connectionId)
                .setKind(kind).setNativeId(nativeId).build();
    }

    private Asset record(Asset.Builder asset) {
        return LedgerWriteServiceGrpc.newBlockingStub(ledgerChannel)
                .recordAsset(RecordAssetRequest.newBuilder().setAsset(asset.setRunId("run-1")).build()).getAsset();
    }

    /** Records a page guarded by an access control that then changed, so the page's access is stale. */
    private EntityRef stalePage(String connectionId) {
        return stalePage(connectionId, "S1", "1");
    }

    private EntityRef stalePage(String connectionId, String space, String nativeId) {
        EntityRef acl = ref(connectionId, "space-acl", space);
        EntityRef page = ref(connectionId, "page", nativeId);
        record(Asset.newBuilder().setRef(acl).setRevisionId("1").setFingerprint("a1"));
        record(Asset.newBuilder().setRef(page).setRevisionId("1").setFingerprint("p1")
                .setAccess(EntityAccess.newBuilder().addControls(acl)
                        .setCompleteness(AclCompleteness.ACL_COMPLETENESS_COMPLETE)));
        record(Asset.newBuilder().setRef(acl).setRevisionId("2").setFingerprint("a2"));
        return page;
    }

    private long rowVersion(EntityRef ref) {
        return LedgerServiceGrpc.newBlockingStub(ledgerChannel)
                .getAsset(GetAssetRequest.newBuilder().setRef(ref).build()).getAsset().getRowVersion();
    }

    // ---- RegisterSink, UnregisterSink, ListSinks ----------------------------------

    @Test
    void registeringASinkStoresWhatDescribeSinkAnswers() throws Exception {
        SinkRegistration registration = registerSink("s3:9200", s3());

        assertThat(registration.getEndpoint()).isEqualTo("s3:9200");
        assertThat(registration.getSink()).isEqualTo(s3().build());
        assertThat(registration.getSchemaFingerprint()).isEqualTo(Schemas.fingerprint(sinkTypes()));
        assertThat(registration.getDescribedAt().getSeconds()).isEqualTo(clock.instant().getEpochSecond());
        assertThat(catalog.listSinks().getSinksList()).containsExactly(registration);
        assertThat(catalog.getSchema(ai.pipestream.integration.v1.GetSchemaRequest.newBuilder()
                .setSchemaFingerprint(registration.getSchemaFingerprint()).build()).getTypes())
                .isEqualTo(sinkTypes());
    }

    @Test
    void aSinkThatCannotBeDescribedOrDescribesItselfWronglyIsRefused() throws Exception {
        assertThat(code(() -> catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint("nobody").build())))
                .isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(code(() -> catalog.registerSink(RegisterSinkRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        connector("a-connector", confluence());
        assertThat(code(() -> catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint("a-connector")
                .build()))).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(code(() -> registerSink("s3", s3().setSinkId("s:3")))).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(code(() -> registerSink("s3", s3().setSecretsType("fixtures.s3.Missing"))))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(catalog.listSinks().getSinksList()).isEmpty();
    }

    @Test
    void theRefusalOfASinkThatCannotBeDescribedHoldsTheCodeAndDescriptionOfItsStatusAlone() throws Exception {
        FakeSink sink = sink("s3:9200", s3());
        sink.failure = Status.UNAVAILABLE.withDescription("io exception")
                .withCause(new IOException("handshake timed out after 10000ms"));

        StatusRuntimeException refused = failure(() -> catalog.registerSink(RegisterSinkRequest.newBuilder()
                .setEndpoint("s3:9200").build()));

        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(refused.getStatus().getDescription())
                .isEqualTo("SinkService at s3:9200 did not describe itself: UNAVAILABLE: io exception");

        sink.failure = Status.DEADLINE_EXCEEDED;
        assertThat(failure(() -> catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint("s3:9200")
                .build())).getStatus().getDescription())
                .isEqualTo("SinkService at s3:9200 did not describe itself: DEADLINE_EXCEEDED");
    }

    @Test
    void anotherEndpointForARegisteredSinkNeedsReplace() throws Exception {
        registerSink("s3-a", s3());
        sink("s3-b", s3().setVersion("2"));

        assertThat(code(() -> catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint("s3-b").build())))
                .isEqualTo(Status.Code.ALREADY_EXISTS);
        SinkRegistration moved = catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint("s3-b")
                .setReplace(true).build()).getRegistration();

        assertThat(moved.getEndpoint()).isEqualTo("s3-b");
        assertThat(catalog.listSinks().getSinksList()).containsExactly(moved);
        assertThat(registerSink("s3-b", s3().setVersion("3")).getSink().getVersion()).isEqualTo("3");
    }

    @Test
    void aSinkCannotTakeTheIdOfAConnectorAndSinksAreListedInIdOrder() throws Exception {
        register("confluence", confluence());

        assertThat(code(() -> registerSink("x", s3().setSinkId("confluence")))).isEqualTo(Status.Code.ALREADY_EXISTS);
        registerSink("s3", s3());
        registerSink("kafka", s3().setSinkId("kafka"));
        assertThat(catalog.listSinks().getSinksList()).extracting(sink -> sink.getSink().getSinkId())
                .containsExactly("kafka", "s3");
    }

    @Test
    void unregisteringASinkRemovesItsBindingsAndTheirSecrets() throws Exception {
        registerSink("s3", s3());
        registerSink("kafka", s3().setSinkId("kafka"));
        put(binding("b1").setSecrets(sinkSecrets(Map.of("access_key", "AK"))));
        put(binding("b2").setSinkId("kafka"));

        String removed = catalog.unregisterSink(UnregisterSinkRequest.newBuilder().setSinkId("s3").build())
                .getSinkId();

        assertThat(removed).isEqualTo("s3");
        assertThat(ids("")).containsExactly("b2");
        assertThat(store.get("secret", "binding:b1")).isNull();
        assertThat(code(() -> catalog.unregisterSink(UnregisterSinkRequest.newBuilder().setSinkId("s3").build())))
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(() -> register("confluence", confluence().setConnectorId("s3")))).isEqualTo(Status.Code.OK);
    }

    // ---- PutSinkBinding: what is checked ------------------------------------------

    @Test
    void aBindingWithoutAnIdGetsOneAndIsStoredWithoutItsSecrets() throws Exception {
        registerSink("s3", s3());

        SinkBinding stored = put(binding("").addKinds("page")
                .setSecrets(sinkSecrets(Map.of("access_key", "AK", "secret_key", "SK"))));

        assertThat(stored.getBindingId()).isNotEmpty().doesNotContain(":");
        assertThat(stored.getSinkId()).isEqualTo("s3");
        assertThat(stored.getKindsList()).containsExactly("page");
        assertThat(stored.getSettings()).isEqualTo(sinkSettings("bucket-"));
        assertThat(stored.hasSecrets()).isFalse();
        assertThat(stored.getStoredSecretsList()).containsExactly("access_key", "secret_key");
        assertThat(catalog.listSinkBindings(ListSinkBindingsRequest.getDefaultInstance()).getBindingsList())
                .containsExactly(stored);
        Any secrets = catalog.bindingSecrets(stored.getBindingId());
        assertThat(read(sinkTypes(), secrets, "access_key")).isEqualTo("AK");
        assertThat(read(sinkTypes(), secrets, "secret_key")).isEqualTo("SK");
    }

    @Test
    void aBindingNeedsARegisteredSinkAnExistingConnectionAndTypedSettingsAndSecrets() throws Exception {
        registerSink("s3", s3());
        registerSink("plain", s3().setSinkId("plain").setSecretsType("").setSettingsType(""));

        assertThat(putCode(binding("b").clearSinkId())).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b").setSinkId("unknown"))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(putCode(binding("b:1"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b").setConnectionId("unknown"))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(putCode(binding("b").addKinds(""))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b").setSettings(settings("https://wrong.example"))))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b").setSecrets(sinkSettings("not-secrets"))))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b").setSettings(sinkSettings("x").toBuilder()
                .setValue(com.google.protobuf.ByteString.copyFrom(new byte[] {(byte) 0x9A, 0x06, 0x01, 0x78})))))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b"), "no_such_secret")).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b").setSecrets(sinkSecrets(Map.of("access_key", "AK"))), "access_key"))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b").setSinkId("plain"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b").setSinkId("plain").clearSettings()
                .setSecrets(sinkSecrets(Map.of("access_key", "AK"))))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(ids("")).isEmpty();
        assertThat(ledgerCalls).isEmpty();
        assertThat(putCode(binding("b").setSinkId("plain").clearSettings())).isEqualTo(Status.Code.OK);
    }

    // ---- PutSinkBinding: secrets ----------------------------------------------------

    @Test
    void aLaterPutKeepsSecretsItDoesNotSendReplacesTheOnesItSendsAndClearsTheOnesNamed() throws Exception {
        registerSink("s3", s3());
        put(binding("b").setSecrets(sinkSecrets(Map.of("access_key", "AK", "secret_key", "SK"))));

        SinkBinding kept = put(binding("b").setSettings(sinkSettings("moved")));
        assertThat(kept.getSettings()).isEqualTo(sinkSettings("moved"));
        assertThat(kept.getStoredSecretsList()).containsExactly("access_key", "secret_key");
        assertThat(read(sinkTypes(), catalog.bindingSecrets("b"), "secret_key")).isEqualTo("SK");

        SinkBinding rotated = put(binding("b").setSecrets(sinkSecrets(Map.of("secret_key", "SK2"))));
        assertThat(rotated.getStoredSecretsList()).containsExactly("access_key", "secret_key");
        assertThat(read(sinkTypes(), catalog.bindingSecrets("b"), "access_key")).isEqualTo("AK");
        assertThat(read(sinkTypes(), catalog.bindingSecrets("b"), "secret_key")).isEqualTo("SK2");

        SinkBinding cleared = put(binding("b"), "access_key");
        assertThat(cleared.getStoredSecretsList()).containsExactly("secret_key");
        assertThat(read(sinkTypes(), catalog.bindingSecrets("b"), "access_key")).isEqualTo("");

        SinkBinding none = put(binding("b"), "secret_key");
        assertThat(none.getStoredSecretsList()).isEmpty();
        assertThat(catalog.bindingSecrets("b")).isEqualTo(Any.getDefaultInstance());
        assertThat(store.get("secret", "binding:b")).isNull();
        assertThat(code(() -> catalog.bindingSecrets("unknown"))).isEqualTo(Status.Code.NOT_FOUND);
    }

    @Test
    void bindingSecretsAreSealedInTheStore() throws Exception {
        registerSink("s3", s3());
        put(binding("b").setSecrets(sinkSecrets(Map.of("secret_key", "a-very-secret-key"))));

        byte[] sealed = store.get("secret", "binding:b");

        assertThat(new String(sealed, java.nio.charset.StandardCharsets.ISO_8859_1))
                .doesNotContain("a-very-secret-key");
        Any opened = Any.parseFrom(AesGcmSeal.fromBase64(KEY).open(sealed));
        assertThat(Typed.name(opened)).isEqualTo(SINK_SECRETS);
        assertThat(new String(store.get("binding", "b"), java.nio.charset.StandardCharsets.ISO_8859_1))
                .doesNotContain("a-very-secret-key");
    }

    // ---- PutSinkBinding: start position ---------------------------------------------

    @Test
    void theFirstPutTakesItsStartPositionFromTheLedgerAndALaterPutKeepsIt() throws Exception {
        registerSink("s3", s3());
        long before = ledgerPosition();

        SinkBinding first = put(binding("b"));
        long between = ledgerPosition();
        SinkBinding later = put(binding("b").setBackfill(true).setResolveAccess(true).addKinds("page"));

        assertThat(first.getStartPosition()).isGreaterThan(before).isLessThan(between);
        assertThat(first.getResolveAccess()).isFalse();
        assertThat(later.getStartPosition()).isEqualTo(first.getStartPosition());
        assertThat(later.getResolveAccess()).isFalse();
        assertThat(later.getBackfill()).isFalse();
        assertThat(later.getKindsList()).containsExactly("page");
        assertThat(ledgerCalls).containsExactly("take");
    }

    @Test
    void aBackfillBindingStartsAtZeroWithoutAskingTheLedger() throws Exception {
        registerSink("s3", s3());

        SinkBinding stored = put(binding("b").setBackfill(true).setResolveAccess(true));

        assertThat(stored.getStartPosition()).isZero();
        assertThat(stored.getBackfill()).isTrue();
        assertThat(stored.getResolveAccess()).isTrue();
        assertThat(ledgerCalls).isEmpty();
    }

    @Test
    void aResolveAccessBindingRefreshesItsConnectionsStaleAccessBeforeItTakesItsPosition() throws Exception {
        registerSink("s3", s3());
        register("confluence", confluence());
        connect("c1");
        connect("c2");
        EntityRef page = stalePage("c1");
        EntityRef other = stalePage("c2");
        long stale = rowVersion(page);
        long otherStale = rowVersion(other);

        SinkBinding stored = put(binding("b").setConnectionId("c1").setResolveAccess(true));

        assertThat(ledgerCalls).containsExactly("refresh c1", "take");
        assertThat(rowVersion(page)).isGreaterThan(stale).isLessThan(stored.getStartPosition());
        assertThat(rowVersion(other)).isEqualTo(otherStale);
        assertThat(LedgerWriteServiceGrpc.newBlockingStub(ledgerChannel)
                .refreshAccess(RefreshAccessRequest.newBuilder().setConnectionId("c1").build()).getAssetsList())
                .isEmpty();
    }

    @Test
    void aResolveAccessBindingRefreshesTheRowsOfEveryAccessControlOfAConnection() throws Exception {
        registerSink("s3", s3());
        register("confluence", confluence());
        connect("c1");
        List<EntityRef> pages = List.of(stalePage("c1", "S1", "1"), stalePage("c1", "S2", "2"),
                stalePage("c1", "S3", "3"));
        List<Long> stale = pages.stream().map(this::rowVersion).toList();

        SinkBinding stored = put(binding("b").setConnectionId("c1").setResolveAccess(true));

        for (int i = 0; i < pages.size(); i++) {
            assertThat(rowVersion(pages.get(i))).isGreaterThan(stale.get(i)).isLessThan(stored.getStartPosition());
        }
    }

    @Test
    void aDefaultResolveAccessBindingRefreshesEveryConnection() throws Exception {
        registerSink("s3", s3());
        register("confluence", confluence());
        connect("c1");
        connect("c2");
        EntityRef page = stalePage("c1");
        EntityRef other = stalePage("c2");
        long stale = rowVersion(page);
        long otherStale = rowVersion(other);

        SinkBinding stored = put(binding("b").setResolveAccess(true));

        assertThat(ledgerCalls).containsExactly("refresh c1", "refresh c2", "take");
        assertThat(rowVersion(page)).isGreaterThan(stale).isLessThan(stored.getStartPosition());
        assertThat(rowVersion(other)).isGreaterThan(otherStale).isLessThan(stored.getStartPosition());
    }

    @Test
    void aBindingKeepsItsSinkAndItsConnection() throws Exception {
        registerSink("s3", s3());
        registerSink("kafka", s3().setSinkId("kafka"));
        register("confluence", confluence());
        connect("c1");
        connect("c2");
        put(binding("b").setConnectionId("c1"));

        assertThat(putCode(binding("b").setConnectionId("c2"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b").setConnectionId("c1").setSinkId("kafka")))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(ids("c1")).containsExactly("b");
    }

    @Test
    void aBindingKeepsTheDeliveryTimeoutOfItsLastPutAndRefusesOneThatIsNotLongerThanZero() throws Exception {
        registerSink("s3", s3());
        com.google.protobuf.Duration timeout = com.google.protobuf.Duration.newBuilder().setSeconds(90).build();

        assertThat(put(binding("b")).hasDeliveryTimeout()).isFalse();
        assertThat(put(binding("b").setDeliveryTimeout(timeout)).getDeliveryTimeout()).isEqualTo(timeout);
        assertThat(catalog.listSinkBindings(ListSinkBindingsRequest.getDefaultInstance()).getBindings(0)
                .getDeliveryTimeout()).isEqualTo(timeout);
        assertThat(putCode(binding("b").setDeliveryTimeout(com.google.protobuf.Duration.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(binding("b").setDeliveryTimeout(com.google.protobuf.Duration.newBuilder()
                .setSeconds(-1)))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(put(binding("b")).hasDeliveryTimeout()).isFalse();
    }

    // ---- ListSinkBindings, DeleteSinkBinding ------------------------------------------

    @Test
    void bindingsAreListedByIdForOneConnectionOrForAll() throws Exception {
        registerSink("s3", s3());
        register("confluence", confluence());
        connect("c1");
        connect("c2");
        put(binding("b-default"));
        put(binding("b-c2").setConnectionId("c2"));
        put(binding("a-c1").setConnectionId("c1"));
        put(binding("c-c1").setConnectionId("c1"));

        assertThat(ids("")).containsExactly("a-c1", "b-c2", "b-default", "c-c1");
        assertThat(ids("c1")).containsExactly("a-c1", "c-c1");
        assertThat(ids("c3")).isEmpty();

        List<String> seen = new ArrayList<>();
        String token = "";
        do {
            ListSinkBindingsResponse page = catalog.listSinkBindings(ListSinkBindingsRequest.newBuilder()
                    .setPageSize(3).setPageToken(token).build());
            page.getBindingsList().forEach(binding -> seen.add(binding.getBindingId()));
            token = page.getNextPageToken();
        } while (!token.isEmpty());
        assertThat(seen).containsExactly("a-c1", "b-c2", "b-default", "c-c1");
    }

    @Test
    void deletingABindingRemovesItAndItsSecrets() throws Exception {
        registerSink("s3", s3());
        put(binding("b").setSecrets(sinkSecrets(Map.of("access_key", "AK"))));

        String removed = catalog.deleteSinkBinding(DeleteSinkBindingRequest.newBuilder().setBindingId("b").build())
                .getBindingId();

        assertThat(removed).isEqualTo("b");
        assertThat(ids("")).isEmpty();
        assertThat(store.get("secret", "binding:b")).isNull();
        assertThat(code(() -> catalog.deleteSinkBinding(DeleteSinkBindingRequest.newBuilder().setBindingId("b")
                .build()))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(put(binding("b")).getStoredSecretsList()).isEmpty();
    }

    @Test
    void deletingAConnectionRemovesTheBindingsMadeForIt() throws Exception {
        registerSink("s3", s3());
        register("confluence", confluence());
        connect("c1");
        put(binding("for-c1").setConnectionId("c1").setSecrets(sinkSecrets(Map.of("access_key", "AK"))));
        put(binding("default"));

        catalog.deleteConnection(DeleteConnectionRequest.newBuilder().setConnectionId("c1").build());

        assertThat(ids("")).containsExactly("default");
        assertThat(store.get("secret", "binding:for-c1")).isNull();
    }
}

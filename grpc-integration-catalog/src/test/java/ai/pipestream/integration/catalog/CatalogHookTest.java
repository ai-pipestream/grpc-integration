package ai.pipestream.integration.catalog;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.GetSchemaRequest;
import ai.pipestream.integration.v1.HookFailurePolicy;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.ListHooksRequest;
import ai.pipestream.integration.v1.ListHooksResponse;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.UnregisterHookRequest;
import com.google.protobuf.Duration;
import io.grpc.Status;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static ai.pipestream.integration.catalog.CatalogFixtures.PAGE;
import static ai.pipestream.integration.catalog.CatalogFixtures.TEXT;
import static ai.pipestream.integration.catalog.CatalogFixtures.code;
import static ai.pipestream.integration.catalog.CatalogFixtures.confluence;
import static ai.pipestream.integration.catalog.CatalogFixtures.hook;
import static ai.pipestream.integration.catalog.CatalogFixtures.kind;
import static ai.pipestream.integration.catalog.CatalogFixtures.parseTypes;
import static ai.pipestream.integration.catalog.CatalogFixtures.s3;
import static org.assertj.core.api.Assertions.assertThat;

/** RegisterHook, UnregisterHook and ListHooks. */
class CatalogHookTest extends CatalogTestBase {

    private HookRegistration put(HookRegistration.Builder hook) {
        return catalog.registerHook(RegisterHookRequest.newBuilder().setHook(hook).build()).getHook();
    }

    private Status.Code putCode(HookRegistration.Builder hook) {
        return code(() -> put(hook));
    }

    private List<String> ids(ListHooksRequest.Builder request) {
        return catalog.listHooks(request.build()).getHooksList().stream()
                .map(HookRegistration::getHookId).toList();
    }

    private static HookRegistration.Builder pre(String id, Action action) {
        return hook(id).setAction(action).setPhase(HookPhase.HOOK_PHASE_PRE);
    }

    // ---- RegisterHook -----------------------------------------------------------

    @Test
    void aRegisteredHookIsStoredAsSentAndItsTypesAreRetained() {
        HookRegistration.Builder parse = hook("parse").setVersion("3").setOrder(-5).setContentKeyed(true)
                .setTimeout(Duration.newBuilder().setSeconds(30))
                .addEmits(kind("text", TEXT)).setTypes(parseTypes());

        HookRegistration stored = put(parse);

        assertThat(stored.getStartPosition()).isPositive();
        assertThat(stored).isEqualTo(parse.setStartPosition(stored.getStartPosition()).build());
        assertThat(catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooksList())
                .containsExactly(stored);
        assertThat(catalog.getSchema(GetSchemaRequest.newBuilder()
                .setSchemaFingerprint(Schemas.fingerprint(parseTypes())).build()).getTypes())
                .isEqualTo(parseTypes());
    }

    @Test
    void aHookNeedsAnIdAnEndpointAnActionAndAPhase() {
        assertThat(putCode(hook(""))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("parse:1"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("parse").clearEndpoint())).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("parse").clearAction())).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("parse").clearPhase())).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("parse").setActionValue(99))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(ids(ListHooksRequest.newBuilder())).isEmpty();
    }

    @Test
    void describeAndProbeAcceptNoHooks() {
        for (Action action : List.of(Action.ACTION_DESCRIBE, Action.ACTION_PROBE)) {
            assertThat(putCode(pre("guard", action))).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(putCode(hook("guard").setAction(action))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        }
    }

    @Test
    void writeWatchAndCustomAcceptPreHooksOnly() {
        for (Action action : List.of(Action.ACTION_WRITE, Action.ACTION_WATCH, Action.ACTION_CUSTOM)) {
            assertThat(putCode(hook("after-" + action.getNumber()).setAction(action)))
                    .isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(putCode(pre("before-" + action.getNumber(), action))).isEqualTo(Status.Code.OK);
        }
        assertThat(putCode(pre("before-extract", Action.ACTION_EXTRACT))).isEqualTo(Status.Code.OK);
        assertThat(putCode(hook("after-fetch").setAction(Action.ACTION_FETCH))).isEqualTo(Status.Code.OK);
    }

    @Test
    void fieldsOfAPreAPostOrACustomHookAreRefusedOnOthers() {
        assertThat(putCode(pre("a", Action.ACTION_EXTRACT).addEmits(kind("text", TEXT)).setTypes(parseTypes())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(pre("b", Action.ACTION_EXTRACT).setContentKeyed(true)))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("c").setCustomActionId("copy_page"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(pre("d", Action.ACTION_CUSTOM).setCustomActionId("copy_page")))
                .isEqualTo(Status.Code.OK);
        assertThat(putCode(hook("e").setTimeout(Duration.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(pre("f", Action.ACTION_EXTRACT).setFailurePolicyValue(99)))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("f").setFailurePolicy(HookFailurePolicy.HOOK_FAILURE_POLICY_CONTINUE)))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(pre("f", Action.ACTION_EXTRACT).setBackfill(true)))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(pre("f", Action.ACTION_EXTRACT).setMaxAttempts(2)))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("f").setMaxAttempts(-1))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("g").addKinds(""))).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void anEmittedKindNeedsItsPayloadTypeInTheHooksTypesOrTheConnectors() throws Exception {
        register("confluence", confluence());

        assertThat(putCode(hook("a").addEmits(kind("text", TEXT)))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("b").addEmits(kind("copy", PAGE)))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("c").setConnectorId("confluence").addEmits(kind("copy", PAGE))))
                .isEqualTo(Status.Code.OK);
        assertThat(putCode(hook("d").addEmits(kind("text", TEXT)).setTypes(parseTypes())))
                .isEqualTo(Status.Code.OK);
        assertThat(putCode(hook("e").addEmits(kind("text", TEXT)).addEmits(kind("text", TEXT))
                .setTypes(parseTypes()))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(putCode(hook("f").addEmits(kind("te:xt", TEXT)).setTypes(parseTypes())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aRegisteredHookIsReplacedOnlyWithReplace() {
        put(hook("parse").setVersion("1"));

        assertThat(putCode(hook("parse").setVersion("2"))).isEqualTo(Status.Code.ALREADY_EXISTS);
        assertThat(catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooks(0).getVersion())
                .isEqualTo("1");

        catalog.registerHook(RegisterHookRequest.newBuilder()
                .setHook(hook("parse").setVersion("2").setOrder(7)).setReplace(true).build());
        List<HookRegistration> hooks = catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooksList();
        assertThat(hooks).hasSize(1);
        assertThat(hooks.get(0).getVersion()).isEqualTo("2");
        assertThat(hooks.get(0).getOrder()).isEqualTo(7);
    }

    @Test
    void aPostHookStartsAtTheLedgerPositionOfTheFirstRegistrationUnderItsVersion() {
        long first = put(hook("parse").setVersion("1").setStartPosition(9_000)).getStartPosition();
        assertThat(first).isPositive().isLessThan(9_000);

        assertThat(replaced(hook("parse").setVersion("1").setOrder(3).setBackfill(true))).isEqualTo(first);
        long second = replaced(hook("parse").setVersion("2"));
        assertThat(second).isGreaterThan(first);
        assertThat(replaced(hook("parse").setVersion("3").setBackfill(true))).isZero();
        assertThat(replaced(hook("parse").setVersion("3"))).isZero();
        assertThat(replaced(pre("parse", Action.ACTION_EXTRACT).setVersion("3").setStartPosition(4))).isZero();
        assertThat(replaced(hook("parse").setVersion("3"))).isGreaterThan(second);
    }

    private long replaced(HookRegistration.Builder hook) {
        catalog.registerHook(RegisterHookRequest.newBuilder().setHook(hook).setReplace(true).build());
        return catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooks(0).getStartPosition();
    }

    @Test
    void aHookAConnectorDeclaresKeepsItsStartWhenTheConnectorIsRegisteredAgain() throws Exception {
        register("confluence", confluence().addHooks(hook("confluence.parse").setVersion("1")));
        long first = catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooks(0).getStartPosition();
        assertThat(first).isPositive();

        register("confluence", confluence().addHooks(hook("confluence.parse").setVersion("1")));
        assertThat(catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooks(0).getStartPosition())
                .isEqualTo(first);
        register("confluence", confluence().addHooks(hook("confluence.parse").setVersion("2")));
        assertThat(catalog.listHooks(ListHooksRequest.getDefaultInstance()).getHooks(0).getStartPosition())
                .isGreaterThan(first);
    }

    @Test
    void onlyAPostHookWithoutBackfillAsksTheLedgerForAPosition() throws Exception {
        put(pre("guard", Action.ACTION_WRITE));
        put(hook("all").setBackfill(true));
        register("confluence", confluence());
        assertThat(ledgerCalls).isEmpty();

        put(hook("parse"));
        assertThat(ledgerCalls).containsExactly("take");
    }

    @Test
    void aHookCannotTakeTheIdOfAConnectorOrASink() throws Exception {
        register("confluence", confluence());
        registerSink("s3", s3());

        assertThat(putCode(hook("confluence"))).isEqualTo(Status.Code.ALREADY_EXISTS);
        assertThat(code(() -> catalog.registerHook(RegisterHookRequest.newBuilder()
                .setHook(hook("s3")).setReplace(true).build()))).isEqualTo(Status.Code.ALREADY_EXISTS);
    }

    @Test
    void aHookAConnectorDeclaredIsChangedOnlyThroughItsConnector() throws Exception {
        register("confluence", confluence().addHooks(hook("confluence.parse")));

        assertThat(code(() -> catalog.registerHook(RegisterHookRequest.newBuilder()
                .setHook(hook("confluence.parse").setVersion("9")).setReplace(true).build())))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(code(() -> catalog.unregisterHook(UnregisterHookRequest.newBuilder()
                .setHookId("confluence.parse").build()))).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(ids(ListHooksRequest.newBuilder())).containsExactly("confluence.parse");
    }

    // ---- UnregisterHook ---------------------------------------------------------

    @Test
    void unregisteringRemovesTheHookAndFreesItsId() throws Exception {
        put(hook("parse"));

        String removed = catalog.unregisterHook(UnregisterHookRequest.newBuilder().setHookId("parse").build())
                .getHookId();

        assertThat(removed).isEqualTo("parse");
        assertThat(ids(ListHooksRequest.newBuilder())).isEmpty();
        assertThat(code(() -> catalog.unregisterHook(UnregisterHookRequest.newBuilder().setHookId("parse")
                .build()))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(() -> register("confluence", confluence().setConnectorId("parse"))))
                .isEqualTo(Status.Code.OK);
    }

    // ---- ListHooks --------------------------------------------------------------

    @Test
    void hooksAreListedByActionPhaseOrderAndId() {
        put(hook("z-post-first").setOrder(-10));
        put(hook("b-post"));
        put(hook("a-post"));
        put(hook("post-late").setOrder(Integer.MAX_VALUE));
        put(hook("post-early").setOrder(Integer.MIN_VALUE));
        put(pre("pre-extract", Action.ACTION_EXTRACT).setOrder(50));
        put(pre("pre-write", Action.ACTION_WRITE));
        put(pre("pre-discover", Action.ACTION_DISCOVER).setOrder(99));

        assertThat(ids(ListHooksRequest.newBuilder())).containsExactly(
                "pre-discover", "pre-extract", "post-early", "z-post-first", "a-post", "b-post", "post-late",
                "pre-write");
    }

    @Test
    void theConnectorFilterKeepsHooksOfThatConnectorAndHooksOfEveryConnector() {
        put(hook("for-confluence").setConnectorId("confluence"));
        put(hook("for-microsoft").setConnectorId("microsoft"));
        put(hook("for-all"));
        put(pre("guard", Action.ACTION_WRITE).setConnectorId("confluence"));

        assertThat(ids(ListHooksRequest.newBuilder().setConnectorId("confluence")))
                .containsExactly("for-all", "for-confluence", "guard");
        assertThat(ids(ListHooksRequest.newBuilder().setConnectorId("confluence").setAction(Action.ACTION_WRITE)))
                .containsExactly("guard");
        assertThat(ids(ListHooksRequest.newBuilder().setAction(Action.ACTION_EXTRACT)))
                .containsExactly("for-all", "for-confluence", "for-microsoft");
    }

    @Test
    void hooksArePagedWithoutAnEmptyLastPage() {
        for (int i = 0; i < 5; i++) {
            put(hook("hook-" + i).setOrder(i).setConnectorId(i % 2 == 0 ? "confluence" : "microsoft"));
        }

        List<String> seen = new ArrayList<>();
        List<Integer> sizes = new ArrayList<>();
        String token = "";
        do {
            ListHooksResponse page = catalog.listHooks(ListHooksRequest.newBuilder()
                    .setConnectorId("confluence").setPageSize(2).setPageToken(token).build());
            page.getHooksList().forEach(hook -> seen.add(hook.getHookId()));
            sizes.add(page.getHooksCount());
            token = page.getNextPageToken();
        } while (!token.isEmpty());

        assertThat(seen).containsExactly("hook-0", "hook-2", "hook-4");
        assertThat(sizes).containsExactly(2, 1);
        assertThat(code(() -> catalog.listHooks(ListHooksRequest.newBuilder().setPageSize(-1).build())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> catalog.listHooks(ListHooksRequest.newBuilder().setPageToken("not a token!")
                .build()))).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }
}

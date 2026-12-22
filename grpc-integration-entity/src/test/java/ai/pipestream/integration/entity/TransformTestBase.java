package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.TransformFixtures.upsert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.HookCompleted;
import ai.pipestream.integration.v1.HookServiceGrpc;
import ai.pipestream.integration.v1.HookVeto;
import ai.pipestream.integration.v1.InvokeRequest;
import ai.pipestream.integration.v1.InvokeResponse;
import ai.pipestream.integration.v1.Mapping;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.Projection;
import ai.pipestream.integration.v1.PutTransformRequest;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.Transform;
import ai.pipestream.integration.v1.TransformInput;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

/**
 * The core around a {@link TransformFixtures.WikiConnector}, with a hook
 * endpoint and a sink, for the Map and Project tests.
 */
abstract class TransformTestBase {

    /** A hook that vetoes when its id is "veto" and completes otherwise. */
    static final class Hooks extends HookServiceGrpc.HookServiceImplBase {

        /** Every invocation received, in order. */
        final List<InvokeRequest> calls = new CopyOnWriteArrayList<>();

        @Override
        public void invoke(InvokeRequest request, StreamObserver<InvokeResponse> observer) {
            calls.add(request);
            observer.onNext(request.getHookId().equals("veto")
                    ? InvokeResponse.newBuilder().setVeto(HookVeto.newBuilder().setReason("not this page")).build()
                    : InvokeResponse.newBuilder().setCompleted(HookCompleted.getDefaultInstance()).build());
            observer.onCompleted();
        }
    }

    /** The connector under the core. */
    final TransformFixtures.WikiConnector connector = new TransformFixtures.WikiConnector(revisionFetch());
    /** The hook endpoint. */
    final Hooks hooks = new Hooks();
    /** The sink of the endpoint. */
    final SinkDeliveryTest.FakeSink sink = new SinkDeliveryTest.FakeSink();
    /** The target of the hook and the sink. */
    final String endpoint = InProcessServerBuilder.generateName();
    /** The core. */
    CoreFixture core;
    private Server endpointServer;

    /**
     * Whether the connector's pages can be fetched at a past revision.
     *
     * @return false unless a test class says otherwise
     */
    boolean revisionFetch() {
        return false;
    }

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5));
        endpointServer = InProcessServerBuilder.forName(endpoint).addService(hooks).addService(sink).build().start();
    }

    @AfterEach
    void stop() {
        core.close();
        endpointServer.shutdownNow();
    }

    /** Runs one Extract pass over the entities to its end. */
    void extract(Entity... entities) {
        List<ExtractEvent> frames = new ArrayList<>();
        for (Entity entity : entities) {
            frames.add(upsert(entity));
        }
        frames.add(ExtractEvent.newBuilder().setPassCompleted(PassCompleted.getDefaultInstance()).build());
        connector.extractFrames = frames;
        String run = core.stub.startExtract(StartExtractRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getRun().getRunId();
        List<WatchRunResponse> log = new ArrayList<>();
        core.stub.withDeadlineAfter(10, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(run)
                .build()).forEachRemaining(log::add);
        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
    }

    /** Stores a mapping under an id and returns it as stored. */
    Transform put(String transformId, Mapping.Builder mapping) {
        return core.catalog.putTransform(PutTransformRequest.newBuilder().setTransform(Transform.newBuilder()
                .setTransformId(transformId).setDisplayName(transformId).setMapping(mapping)).build())
                .getTransform();
    }

    /** Stores a projection under an id and returns it as stored. */
    Transform put(String transformId, Projection.Builder projection) {
        return core.catalog.putTransform(PutTransformRequest.newBuilder().setTransform(Transform.newBuilder()
                .setTransformId(transformId).setDisplayName(transformId).setProjection(projection)).build())
                .getTransform();
    }

    /** The row of an entity. */
    Asset row(EntityRef ref) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref).build()).getAsset();
    }

    /** The ref of an entity a transform derived. */
    static EntityRef derived(String transformId, String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId(transformId).setConnectionId(CoreFixture.CONNECTION)
                .setKind(kind).setNativeId(nativeId).build();
    }

    /** A recorded revision of a page as the input of a transform. */
    static TransformInput recorded(String nativeId, String revisionId) {
        return TransformInput.newBuilder().setRevision(revision(TransformFixtures.ref("page", nativeId), revisionId))
                .build();
    }

    /** One revision of an entity. */
    static EntityRevision revision(EntityRef ref, String revisionId) {
        return EntityRevision.newBuilder().setRef(ref).setRevisionId(revisionId).build();
    }

    /** The native ids of the upserts among changes, in order. */
    static List<String> upserted(List<Change> changes) {
        return changes.stream().filter(change -> change.getOperation()
                == ChangeOperation.CHANGE_OPERATION_UPSERT)
                .map(change -> change.getEntity().getRef().getNativeId()).toList();
    }

    /** The native ids of the deletes among changes, in order. */
    static List<String> deleted(List<Change> changes) {
        return changes.stream().filter(change -> change.getOperation()
                == ChangeOperation.CHANGE_OPERATION_DELETE)
                .map(change -> change.getEntity().getRef().getNativeId()).toList();
    }

    /** Runs a call that must fail with a status code and returns the failure. */
    static StatusRuntimeException refused(Status.Code code, Runnable call) {
        StatusRuntimeException failure = assertThrows(StatusRuntimeException.class, call::run);
        assertThat(failure.getStatus().getCode()).as(failure.toString()).isEqualTo(code);
        return failure;
    }

    /** The ErrorInfo reason of a failure. */
    static String reason(StatusRuntimeException failure) {
        try {
            return StatusProto.fromThrowable(failure).getDetails(0).unpack(ErrorInfo.class).getReason();
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException(e);
        }
    }
}

package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.PassRecorded;
import ai.pipestream.integration.v1.PutCheckpointResponse;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.StartWatchRequest;
import ai.pipestream.integration.v1.WatchAck;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchOpen;
import ai.pipestream.integration.v1.WatchRequest;
import ai.pipestream.integration.v1.WatchResponse;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;
import com.google.rpc.RetryInfo;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * The change feed of a watch run. It opens the connector's
 * {@code WatchChanges} from the run's cursors, records every frame of every
 * pass and acks it; after each pass_completed it begins the next pass, then
 * reconciles, merges the cursors into the checkpoint and logs PassRecorded.
 * The stream is opened again from the stored checkpoint after UNAVAILABLE or
 * RESOURCE_EXHAUSTED (after RetryInfo's delay or a backoff), and when a
 * scope the run covers is deleted, by the stream itself or on the ledger, or
 * is left out of a checkpoint merge. Every other failure ends the feed.
 */
final class WatchFeed {

    private static final Duration FIRST_BACKOFF = Duration.ofSeconds(1);
    private static final Duration MAX_BACKOFF = Duration.ofMinutes(1);

    /** What the run thread reads from an open stream. */
    private sealed interface Item {
    }

    /** A connector frame. */
    private record Frame(WatchChangesResponse response) implements Item {
    }

    /** The connector stream, or the ledger watch, failed. */
    private record Failed(Throwable failure) implements Item {
    }

    /** The connector ended its stream. */
    private record Ended() implements Item {
    }

    /** A scope the run covers was deleted: open the stream again. */
    private record Reopen() implements Item {
    }

    /** One open connector stream. */
    private static final class Stream {

        private final BlockingQueue<Item> items = new LinkedBlockingQueue<>();
        private final Set<String> covered = new HashSet<>();
        private volatile ClientCallStreamObserver<WatchChangesRequest> requests;
    }

    private final Connectors connectors;
    private final PassSteps steps;
    private final RunLog log;
    private final LedgerServiceGrpc.LedgerServiceStub ledger;

    /**
     * Creates the feed runner.
     *
     * @param connectors resolves the saved connections
     * @param steps the ledger steps of a pass
     * @param log the store and log of the runs
     * @param ledger watches the ledger for deleted scopes
     */
    WatchFeed(Connectors connectors, PassSteps steps, RunLog log, LedgerServiceGrpc.LedgerServiceStub ledger) {
        this.connectors = connectors;
        this.steps = steps;
        this.log = log;
        this.ledger = ledger;
    }

    /**
     * Runs the feed until the run is cancelled or the feed fails.
     *
     * @param run the watch run
     * @param firstOpen true when the run was just started, so skip_initial_pass applies
     */
    void run(ActiveRun run, boolean firstOpen) {
        Duration backoff = FIRST_BACKOFF;
        boolean skipInitialPass = firstOpen && run.snapshot().getWatchRequest().getSkipInitialPass();
        while (true) {
            long passes = run.snapshot().getPasses();
            try {
                stream(run, skipInitialPass);
            } catch (StatusRuntimeException e) {
                Status.Code code = e.getStatus().getCode();
                if (run.context.isCancelled()
                        || (code != Status.Code.UNAVAILABLE && code != Status.Code.RESOURCE_EXHAUSTED)) {
                    throw e;
                }
                if (run.snapshot().getPasses() > passes) {
                    backoff = FIRST_BACKOFF;
                }
                pause(run.context, retryDelay(e).orElse(backoff));
                backoff = backoff.multipliedBy(2).compareTo(MAX_BACKOFF) > 0 ? MAX_BACKOFF : backoff.multipliedBy(2);
            }
            skipInitialPass = false;
        }
    }

    /** Opens one connector stream and records its frames until it must be opened again. */
    private void stream(ActiveRun run, boolean skipInitialPass) {
        Run current = run.snapshot();
        StartWatchRequest request = current.getWatchRequest();
        Connectors.Resolved connection = connectors.saved(current.getConnectionId());
        List<ScopeCursor> since = since(current);
        Stream stream = new Stream();
        request.getScopeList().forEach(scope -> stream.covered.add(key(scope)));
        since.forEach(cursor -> stream.covered.add(key(cursor.getScope())));
        Any options = request.hasOptions() ? request.getOptions() : Any.getDefaultInstance();
        PassSteps.Pass pass = steps.begin(run, source(connection, current, current.getPasses() + 1, options),
                trigger(request));
        Context.CancellableContext streamContext = run.context.withCancellation();
        try {
            streamContext.run(() -> {
                ledger.watch(WatchRequest.newBuilder().setConnectionId(current.getConnectionId()).build(),
                        scopeWatcher(stream, streamContext));
                ConnectorServiceGrpc.newStub(connection.channel()).watchChanges(connectorObserver(stream));
            });
            stream.requests.onNext(WatchChangesRequest.newBuilder().setOpen(open(connection, current, since,
                    skipInitialPass)).build());
            while (true) {
                Item item = take(stream);
                switch (item) {
                    case Frame frame -> {
                        pass = frame(run, connection, pass, stream, frame.response().getEvent());
                        stream.requests.onNext(WatchChangesRequest.newBuilder().setAck(WatchAck.newBuilder()
                                .setThroughSequence(frame.response().getSequence())).build());
                        if (pass == null) {
                            return;
                        }
                        stream.requests.request(1);
                    }
                    case Failed failed -> throw failed.failure() instanceof StatusRuntimeException status ? status
                            : Status.fromThrowable(failed.failure()).asRuntimeException();
                    case Ended ended -> throw Status.INTERNAL.withDescription("connector " + connection.connectorId()
                            + " ended the WatchChanges stream").asRuntimeException();
                    case Reopen reopen -> {
                        return;
                    }
                }
            }
        } finally {
            streamContext.cancel(null);
        }
    }

    /**
     * Handles one connector frame.
     *
     * @return the pass the next frame belongs to, or null when the stream must be opened again
     */
    private PassSteps.Pass frame(ActiveRun run, Connectors.Resolved connection, PassSteps.Pass pass, Stream stream,
            ExtractEvent event) {
        switch (event.getEventCase()) {
            case CHANGE -> {
                steps.record(pass, event.getChange());
                if (deletesCoveredScope(stream, event.getChange())) {
                    return null;
                }
            }
            case ENTITY_ERROR -> steps.entityError(pass, event.getEntityError());
            case SCOPE_COMPLETED -> steps.marker(pass, event.getScopeCompleted());
            case SOURCE_EVENT -> steps.frame(run, event);
            case PASS_COMPLETED -> {
                steps.frame(run, event);
                return passCompleted(run, connection, pass, stream, event.getPassCompleted());
            }
            default -> throw Status.INTERNAL.withDescription("connector " + connection.connectorId()
                    + " sent a WatchChanges frame with no event").asRuntimeException();
        }
        return pass;
    }

    /**
     * Ends a pass: begins the next one, reconciles, merges the checkpoint and
     * logs PassRecorded.
     *
     * @return the next pass, or null when the merge left a scope out
     */
    private PassSteps.Pass passCompleted(ActiveRun run, Connectors.Resolved connection, PassSteps.Pass pass,
            Stream stream, PassCompleted completed) {
        Run current = run.snapshot();
        StartWatchRequest request = current.getWatchRequest();
        long number = current.getPasses() + 1;
        PassSteps.Pass next = steps.begin(run, source(connection, current, number + 1,
                request.hasOptions() ? request.getOptions() : Any.getDefaultInstance()), trigger(request));
        boolean full = completed.getFull();
        int reconciled = steps.reconcile(pass, request.getReconcile() || (full && request.hasFullPassInterval()));
        PutCheckpointResponse merged = steps.checkpoint(pass, completed.getCursorsList());
        completed.getCursorsList().forEach(cursor -> stream.covered.add(key(cursor.getScope())));
        Timestamp now = now();
        run.update(builder -> {
            builder.setPasses(number).setLastPassAt(now).clearCursors().addAllCursors(completed.getCursorsList())
                    .setReconciled(builder.getReconciled() + reconciled);
            if (full) {
                builder.setLastFullPassAt(completed.hasCompletedAt() ? completed.getCompletedAt() : now);
            }
        });
        log.store().put(run.snapshot());
        log.append(run.runId(), WatchRunResponse.newBuilder().setPassRecorded(PassRecorded.newBuilder()
                .setPass(number).setPassRunId(pass.passRunId()).addAllCursors(completed.getCursorsList())
                .putAllEntityCounts(pass.counts()).setErrors(pass.errors()).setReconciled(reconciled)
                .setBeginPosition(pass.begin()).setFull(full)));
        return merged.getSkippedScopesCount() > 0 ? null : next;
    }

    /** The cursors a stream opens from: the stored checkpoint once a pass was recorded or when resuming. */
    private List<ScopeCursor> since(Run run) {
        StartWatchRequest request = run.getWatchRequest();
        if (run.getPasses() == 0 && request.getSinceCount() > 0) {
            return request.getSinceList();
        }
        if (run.getPasses() == 0 && !request.getResume()) {
            return List.of();
        }
        return steps.stored(run.getConnectionId(), request.getScopeList());
    }

    private static WatchOpen open(Connectors.Resolved connection, Run run, List<ScopeCursor> since,
            boolean skipInitialPass) {
        StartWatchRequest request = run.getWatchRequest();
        WatchOpen.Builder open = WatchOpen.newBuilder().setConnection(connection.context())
                .addAllScope(request.getScopeList()).addAllKinds(request.getKindsList()).addAllSince(since)
                .setMetadataOnly(request.getMetadataOnly()).setRunId(run.getRunId())
                .setIncludeSecurity(request.getIncludeSecurity()).setOnExpiredCursor(request.getOnExpiredCursor())
                .setSkipInitialPass(skipInitialPass);
        if (request.hasOptions()) {
            open.setOptions(request.getOptions());
        }
        if (request.hasPollInterval()) {
            open.setPollInterval(request.getPollInterval());
        }
        if (request.hasFullPassInterval()) {
            open.setFullPassInterval(request.getFullPassInterval());
        }
        if (run.hasLastFullPassAt()) {
            open.setLastFullPassAt(run.getLastFullPassAt());
        }
        return open.build();
    }

    private static PostHooks.Trigger trigger(StartWatchRequest request) {
        return new PostHooks.Trigger(Action.ACTION_WATCH, request);
    }

    private static EntityRecorder.Source source(Connectors.Resolved connection, Run run, long pass, Any options) {
        return new EntityRecorder.Source(connection.registration(), run.getConnectionId(),
                run.getRunId() + "-pass-" + pass, options);
    }

    /** Passes the connector's frames to the run thread one at a time. */
    private static ClientResponseObserver<WatchChangesRequest, WatchChangesResponse> connectorObserver(Stream stream) {
        return new ClientResponseObserver<>() {
            @Override
            public void beforeStart(ClientCallStreamObserver<WatchChangesRequest> requests) {
                stream.requests = requests;
                requests.disableAutoRequestWithInitial(1);
            }

            @Override
            public void onNext(WatchChangesResponse response) {
                stream.items.add(new Frame(response));
            }

            @Override
            public void onError(Throwable failure) {
                stream.items.add(new Failed(failure));
            }

            @Override
            public void onCompleted() {
                stream.items.add(new Ended());
            }
        };
    }

    /** True when the change deletes a scope the stream covers. */
    private static boolean deletesCoveredScope(Stream stream, Change change) {
        return change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE
                && stream.covered.contains(key(change.getEntity().getRef()));
    }

    /** Asks for the stream to be opened again when the row of a covered scope is deleted. */
    private static StreamObserver<WatchResponse> scopeWatcher(Stream stream, Context.CancellableContext context) {
        return new StreamObserver<>() {
            @Override
            public void onNext(WatchResponse response) {
                Asset asset = response.getAsset();
                if (asset.hasDeletedAt() && stream.covered.contains(key(asset.getRef()))) {
                    stream.items.add(new Reopen());
                }
            }

            @Override
            public void onError(Throwable failure) {
                if (!context.isCancelled()) {
                    stream.items.add(new Failed(failure));
                }
            }

            @Override
            public void onCompleted() {
                if (!context.isCancelled()) {
                    stream.items.add(new Failed(Status.UNAVAILABLE
                            .withDescription("the ledger ended its Watch stream").asRuntimeException()));
                }
            }
        };
    }

    private static Item take(Stream stream) {
        try {
            return stream.items.take();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Status.CANCELLED.withDescription("interrupted").asRuntimeException();
        }
    }

    /** Identifies a scope by kind and native id. */
    private static String key(EntityRef ref) {
        return ref.getKind() + "\u0000" + ref.getNativeId();
    }

    /** The delay a RetryInfo detail of the failure asks for. */
    private static Optional<Duration> retryDelay(StatusRuntimeException failure) {
        com.google.rpc.Status status = StatusProto.fromThrowable(failure);
        if (status == null) {
            return Optional.empty();
        }
        for (Any detail : status.getDetailsList()) {
            if (detail.is(RetryInfo.class)) {
                try {
                    RetryInfo retry = detail.unpack(RetryInfo.class);
                    if (retry.hasRetryDelay()) {
                        return Optional.of(Duration.ofSeconds(retry.getRetryDelay().getSeconds(),
                                retry.getRetryDelay().getNanos()));
                    }
                } catch (InvalidProtocolBufferException e) {
                    return Optional.empty();
                }
            }
        }
        return Optional.empty();
    }

    /** Waits for a delay; ends early with CANCELLED when the run is cancelled. */
    private static void pause(Context.CancellableContext context, Duration delay) {
        CountDownLatch cancelled = new CountDownLatch(1);
        Context.CancellationListener listener = ignored -> cancelled.countDown();
        context.addListener(listener, Runnable::run);
        try {
            cancelled.await(delay.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            context.removeListener(listener);
        }
        if (context.isCancelled() || Thread.currentThread().isInterrupted()) {
            throw Status.CANCELLED.withDescription("run cancelled").asRuntimeException();
        }
    }

    private static Timestamp now() {
        Instant now = Instant.now();
        return Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
    }
}

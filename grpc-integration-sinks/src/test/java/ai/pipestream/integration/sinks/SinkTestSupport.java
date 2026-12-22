package ai.pipestream.integration.sinks;

import ai.pipestream.integration.catalog.AesGcmSeal;
import ai.pipestream.integration.catalog.SecretSeal;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import com.google.protobuf.Any;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** A sink served in process, and the deliveries tests send it. */
final class SinkTestSupport implements AutoCloseable {

    /** 32 bytes of zero. */
    static final String SECRET_KEY = Base64.getEncoder().encodeToString(new byte[32]);

    private final DeliverySink sink;
    private final Server server;
    private final ManagedChannel channel;
    final SinkServiceGrpc.SinkServiceBlockingStub blocking;
    private final SinkServiceGrpc.SinkServiceStub async;

    SinkTestSupport(DeliverySink sink) throws IOException {
        this.sink = sink;
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).addService(new SinkGrpcService(sink)).build().start();
        channel = InProcessChannelBuilder.forName(name).build();
        blocking = SinkServiceGrpc.newBlockingStub(channel);
        async = SinkServiceGrpc.newStub(channel);
    }

    static EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("fake").setConnectionId("conn-1").setKind(kind)
                .setNativeId(nativeId).build();
    }

    static Change change(ChangeOperation operation, EntityRef ref, long rowVersion) {
        return Change.newBuilder().setChangeId("c" + rowVersion).setOperation(operation).setRowVersion(rowVersion)
                .setEntity(Entity.newBuilder().setRef(ref).setRevisionId("r" + rowVersion)
                        .setPayload(Any.pack(Timestamp.newBuilder().setSeconds(rowVersion).build())))
                .build();
    }

    /** A seal for the state of an OKF sink; every call seals with the same key. */
    static SecretSeal seal() {
        return AesGcmSeal.fromBase64(SECRET_KEY);
    }

    static DeliverRequest request(String id, Message settings, Change change) {
        return DeliverRequest.newBuilder().setDeliveryId(id).setBindingId("b1").setRunId("run-1")
                .setSettings(Any.pack(settings)).setChange(change).build();
    }

    /** Sends the requests on one Deliver stream and returns the answers, in the order they came. */
    List<DeliverResponse> deliver(DeliverRequest... requests) throws Exception {
        List<DeliverResponse> answers = new ArrayList<>();
        CompletableFuture<Void> done = new CompletableFuture<>();
        StreamObserver<DeliverRequest> stream = async.deliver(new StreamObserver<>() {
            @Override
            public void onNext(DeliverResponse response) {
                synchronized (answers) {
                    answers.add(response);
                }
            }

            @Override
            public void onError(Throwable failure) {
                done.completeExceptionally(failure);
            }

            @Override
            public void onCompleted() {
                done.complete(null);
            }
        });
        for (DeliverRequest request : requests) {
            stream.onNext(request);
        }
        stream.onCompleted();
        done.get(10, TimeUnit.SECONDS);
        return answers;
    }

    @Override
    public void close() {
        channel.shutdownNow();
        server.shutdownNow();
        sink.close();
    }
}

package ai.pipestream.server;

import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

class FlowControlInterceptorTest {

    private static final MethodDescriptor.Marshaller<String> TEXT = new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(String value) {
            return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public String parse(InputStream stream) {
            try {
                return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }
    };
    private static final MethodDescriptor<String, String> ECHO = MethodDescriptor.<String, String>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY).setFullMethodName("test.Test/Echo")
            .setRequestMarshaller(TEXT).setResponseMarshaller(TEXT).build();
    private static final MethodDescriptor<String, String> COUNT = MethodDescriptor.<String, String>newBuilder()
            .setType(MethodDescriptor.MethodType.SERVER_STREAMING).setFullMethodName("test.Test/Count")
            .setRequestMarshaller(TEXT).setResponseMarshaller(TEXT).build();

    private final CompletableFuture<Throwable> sendFailure = new CompletableFuture<>();
    private final CountDownLatch sending = new CountDownLatch(1);
    private Server server;
    private ManagedChannel channel;

    private void start() throws Exception {
        ServerServiceDefinition service = ServerServiceDefinition.builder("test.Test")
                .addMethod(ECHO, ServerCalls.asyncUnaryCall((request, observer) -> {
                    observer.onNext("echo " + request);
                    observer.onCompleted();
                }))
                .addMethod(COUNT, ServerCalls.asyncServerStreamingCall((request, observer) -> {
                    try {
                        for (int i = 0; i < Integer.parseInt(request); i++) {
                            sending.countDown();
                            observer.onNext(String.valueOf(i));
                        }
                        observer.onCompleted();
                    } catch (RuntimeException e) {
                        sendFailure.complete(e);
                    }
                }))
                .build();
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(ServerInterceptors.intercept(service, new FlowControlInterceptor()))
                .build().start();
        channel = InProcessChannelBuilder.forName(name).build();
    }

    @AfterEach
    void stop() {
        if (channel != null) {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    @Test
    void aUnaryCallPassesThrough() throws Exception {
        start();
        assertThat(ClientCalls.blockingUnaryCall(channel, ECHO, CallOptions.DEFAULT, "hi")).isEqualTo("echo hi");
    }

    @Test
    void aStreamReachesTheClientWhole() throws Exception {
        start();
        List<String> got = new ArrayList<>();
        Iterator<String> it = ClientCalls.blockingServerStreamingCall(channel, COUNT, CallOptions.DEFAULT, "500");
        it.forEachRemaining(got::add);
        assertThat(got).hasSize(500).startsWith("0", "1").endsWith("499");
    }

    @Test
    void aCancelledStreamFailsTheNextSendWithCancelled() throws Exception {
        start();
        ClientCall<String, String> call = channel.newCall(COUNT, CallOptions.DEFAULT);
        call.start(new ClientCall.Listener<>() {
        }, new Metadata());
        call.sendMessage("1000000");
        call.halfClose();
        // The client requests no message, so the transport is not ready and the send parks.
        assertThat(sending.await(10, TimeUnit.SECONDS)).isTrue();
        call.cancel("test", null);
        Throwable failure = sendFailure.get(10, TimeUnit.SECONDS);
        assertThat(failure).isInstanceOf(StatusRuntimeException.class);
        assertThat(((StatusRuntimeException) failure).getStatus().getCode()).isEqualTo(Status.Code.CANCELLED);
    }

    @Test
    void aCancelledContextFailsTheWaitWithCancelled() {
        Context.CancellableContext context = Context.current().withCancellation();
        context.cancel(null);
        ServerCall<String, String> call = new ServerCall<>() {
            @Override
            public void request(int numMessages) {
            }

            @Override
            public void sendHeaders(Metadata headers) {
            }

            @Override
            public void sendMessage(String message) {
            }

            @Override
            public void close(Status status, Metadata trailers) {
            }

            @Override
            public boolean isCancelled() {
                return false;
            }

            @Override
            public boolean isReady() {
                return false;
            }

            @Override
            public MethodDescriptor<String, String> getMethodDescriptor() {
                return COUNT;
            }
        };
        StatusRuntimeException thrown = catchThrowableOfType(
                StatusRuntimeException.class, () -> FlowControlInterceptor.awaitReady(call, context));
        assertThat(thrown.getStatus().getCode()).isEqualTo(Status.Code.CANCELLED);
    }
}

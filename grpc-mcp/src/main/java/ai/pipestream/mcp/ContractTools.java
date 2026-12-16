package ai.pipestream.mcp;

import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.ListConnectorsRequest;
import ai.pipestream.integration.v1.ListHooksRequest;
import ai.pipestream.integration.v1.ListHooksResponse;
import ai.pipestream.integration.v1.ListSinksRequest;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.TypeRegistry;
import com.google.protobuf.util.JsonFormat;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.MethodDescriptor;
import io.grpc.ServiceDescriptor;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.ProtoMethodDescriptorSupplier;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.ClientCalls;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.spec.McpSchema;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * One MCP tool per rpc of the core's {@code CatalogService},
 * {@code EntityService} and {@code LedgerService} (the ledger's write
 * service is the core's own and has none). A tool is named after its
 * service and rpc ({@code catalog_create_connection},
 * {@code entity_start_extract}, {@code ledger_list_assets}); its arguments
 * are the request in proto3 JSON, described by the contract's comments, and
 * it answers the response in proto3 JSON. {@code Any} fields are read and
 * written with the types the connectors, hooks and sinks registered in the
 * catalog. A server-streaming rpc answers its frames, up to
 * {@code maxFrames} or until {@code waitSeconds} pass. A failed call
 * answers an error result with the status and its details.
 */
public final class ContractTools {

    /** Deadline of a unary call. */
    static final long UNARY_SECONDS = 120;
    /** Frames a streaming tool answers when maxFrames is not given. */
    static final int DEFAULT_MAX_FRAMES = 200;
    /** How long a streaming tool reads when waitSeconds is not given. */
    static final int DEFAULT_WAIT_SECONDS = 30;

    private static final String MAX_FRAMES = "maxFrames";
    private static final String WAIT_SECONDS = "waitSeconds";

    private final Channel channel;
    private final ContractDescriptors descriptors;
    private final ContractSchemas schemas;

    private ContractTools(Channel channel, ContractDescriptors descriptors) {
        this.channel = channel;
        this.descriptors = descriptors;
        this.schemas = new ContractSchemas(descriptors);
    }

    /**
     * The tools over a channel to the core.
     *
     * @param channel a channel to the core process, owned by the caller
     * @return one tool per rpc
     */
    public static List<McpServerFeatures.SyncToolSpecification> of(Channel channel) {
        ContractTools tools = new ContractTools(channel, ContractDescriptors.load());
        List<McpServerFeatures.SyncToolSpecification> specs = new ArrayList<>();
        for (ServiceDescriptor service : ContractDescriptors.SERVICES) {
            for (MethodDescriptor<?, ?> method : service.getMethods()) {
                specs.add(tools.tool(method));
            }
        }
        return specs;
    }

    /**
     * The tool name of an rpc: the service without "Service", then the rpc, in snake case.
     *
     * @param fullMethodName {@code package.Service/Method}
     * @return for example {@code catalog_create_connection}
     */
    static String name(String fullMethodName) {
        String service = MethodDescriptor.extractFullServiceName(fullMethodName);
        service = service.substring(service.lastIndexOf('.') + 1);
        if (service.endsWith("Service")) {
            service = service.substring(0, service.length() - "Service".length());
        }
        return snake(service) + "_" + snake(MethodDescriptor.extractBareMethodName(fullMethodName));
    }

    private static String snake(String camel) {
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < camel.length(); i++) {
            char c = camel.charAt(i);
            if (Character.isUpperCase(c) && i > 0) {
                out.append('_');
            }
            out.append(Character.toLowerCase(c));
        }
        return out.toString().toLowerCase(Locale.ROOT);
    }

    private McpServerFeatures.SyncToolSpecification tool(MethodDescriptor<?, ?> method) {
        com.google.protobuf.Descriptors.MethodDescriptor proto =
                ((ProtoMethodDescriptorSupplier) method.getSchemaDescriptor()).getMethodDescriptor();
        boolean streaming = method.getType() == MethodDescriptor.MethodType.SERVER_STREAMING;
        Map<String, Object> controls = new LinkedHashMap<>();
        String description = descriptors.comment(proto.getFullName());
        if (streaming) {
            controls.put(MAX_FRAMES, Map.of("type", "integer", "description",
                    "Most frames to answer; default " + DEFAULT_MAX_FRAMES + "."));
            controls.put(WAIT_SECONDS, Map.of("type", "integer", "description",
                    "Longest time to read the stream; default " + DEFAULT_WAIT_SECONDS + "."));
            description += " Answers the stream's frames.";
        }
        MethodDescriptor<Message, Message> call = MethodDescriptor.<Message, Message>newBuilder()
                .setType(method.getType()).setFullMethodName(method.getFullMethodName())
                .setRequestMarshaller(ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(proto.getInputType())))
                .setResponseMarshaller(ProtoUtils.marshaller(
                        DynamicMessage.getDefaultInstance(proto.getOutputType())))
                .build();
        return McpServerFeatures.SyncToolSpecification.builder()
                .tool(McpSchema.Tool.builder(name(method.getFullMethodName()),
                        schemas.of(proto.getInputType(), controls)).description(description).build())
                .callHandler((exchange, request) -> call(call, proto, streaming, request.arguments()))
                .build();
    }

    private McpSchema.CallToolResult call(MethodDescriptor<Message, Message> method,
            com.google.protobuf.Descriptors.MethodDescriptor proto, boolean streaming, Map<String, Object> arguments) {
        Map<String, Object> args = arguments == null ? new LinkedHashMap<>() : new LinkedHashMap<>(arguments);
        int maxFrames = streaming ? McpJson.argInt(args, MAX_FRAMES, DEFAULT_MAX_FRAMES) : 0;
        int waitSeconds = streaming ? McpJson.argInt(args, WAIT_SECONDS, DEFAULT_WAIT_SECONDS) : 0;
        args.remove(MAX_FRAMES);
        args.remove(WAIT_SECONDS);
        try {
            TypeRegistry registry = registry();
            DynamicMessage.Builder request = DynamicMessage.newBuilder(proto.getInputType());
            try {
                JsonFormat.parser().usingTypeRegistry(registry).merge(McpJson.write(args), request);
            } catch (InvalidProtocolBufferException e) {
                return error("the arguments are not a valid " + proto.getInputType().getFullName() + ": "
                        + e.getMessage());
            }
            JsonFormat.Printer printer = JsonFormat.printer().usingTypeRegistry(registry);
            if (!streaming) {
                Message response = ClientCalls.blockingUnaryCall(channel, method,
                        CallOptions.DEFAULT.withDeadlineAfter(UNARY_SECONDS, TimeUnit.SECONDS), request.build());
                return text(printer.print(response));
            }
            return frames(method, request.build(), printer, maxFrames, waitSeconds);
        } catch (StatusRuntimeException e) {
            return error(status(e));
        } catch (InvalidProtocolBufferException | IllegalArgumentException e) {
            return error(e.getMessage());
        }
    }

    /** Reads a server stream until it ends, maxFrames frames arrive or waitSeconds pass. */
    private McpSchema.CallToolResult frames(MethodDescriptor<Message, Message> method, Message request,
            JsonFormat.Printer printer, int maxFrames, int waitSeconds) throws InvalidProtocolBufferException {
        List<String> frames = new ArrayList<>();
        boolean complete = false;
        String stopped = "";
        try (Context.CancellableContext context = Context.current().withCancellation()) {
            Context previous = context.attach();
            try {
                Iterator<Message> stream = ClientCalls.blockingServerStreamingCall(channel, method,
                        CallOptions.DEFAULT.withDeadlineAfter(waitSeconds, TimeUnit.SECONDS), request);
                while (frames.size() < maxFrames && stream.hasNext()) {
                    frames.add(printer.print(stream.next()));
                }
                complete = frames.size() < maxFrames;
            } catch (StatusRuntimeException e) {
                if (frames.isEmpty() || e.getStatus().getCode() != io.grpc.Status.Code.DEADLINE_EXCEEDED) {
                    throw e;
                }
                stopped = "read for " + waitSeconds + " s";
            } finally {
                context.detach(previous);
            }
        }
        StringBuilder body = new StringBuilder("{\"frames\":[").append(String.join(",", frames))
                .append("],\"complete\":").append(complete);
        if (!stopped.isEmpty()) {
            body.append(",\"stopped\":").append(McpJson.write(stopped));
        }
        return text(body.append('}').toString());
    }

    /** The contract's types and those registered in the catalog by connectors, hooks and sinks. */
    private TypeRegistry registry() {
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(UNARY_SECONDS, TimeUnit.SECONDS);
        List<FileDescriptorSet> sets = new ArrayList<>();
        catalog.listConnectors(ListConnectorsRequest.getDefaultInstance()).getConnectorsList()
                .forEach(registration -> sets.add(registration.getConnector().getTypes()));
        catalog.listSinks(ListSinksRequest.getDefaultInstance()).getSinksList()
                .forEach(registration -> sets.add(registration.getSink().getTypes()));
        String token = "";
        do {
            ListHooksResponse page = catalog.listHooks(ListHooksRequest.newBuilder().setPageToken(token).build());
            page.getHooksList().forEach(hook -> sets.add(hook.getTypes()));
            token = page.getNextPageToken();
        } while (!token.isEmpty());
        return descriptors.registry(sets);
    }

    /** The status of a failed call, with its details in proto3 JSON when they print. */
    private String status(StatusRuntimeException failure) {
        String text = failure.getStatus().getCode() + ": " + failure.getStatus().getDescription();
        com.google.rpc.Status status = StatusProto.fromThrowable(failure);
        if (status == null || status.getDetailsCount() == 0) {
            return text;
        }
        try {
            return text + " " + JsonFormat.printer().usingTypeRegistry(descriptors.registry(List.of()))
                    .omittingInsignificantWhitespace().print(status);
        } catch (InvalidProtocolBufferException e) {
            return text;
        }
    }

    private static McpSchema.CallToolResult text(String body) {
        return McpSchema.CallToolResult.builder().content(List.of(McpSchema.TextContent.builder(body).build()))
                .build();
    }

    private static McpSchema.CallToolResult error(String message) {
        return McpSchema.CallToolResult.builder().content(List.of(McpSchema.TextContent.builder(message).build()))
                .isError(true).build();
    }
}

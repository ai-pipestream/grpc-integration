package ai.pipestream.mcp;

import io.grpc.netty.shaded.io.netty.bootstrap.ServerBootstrap;
import io.grpc.netty.shaded.io.netty.channel.Channel;
import io.grpc.netty.shaded.io.netty.channel.ChannelHandlerContext;
import io.grpc.netty.shaded.io.netty.channel.ChannelInitializer;
import io.grpc.netty.shaded.io.netty.channel.EventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.MultiThreadIoEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.SimpleChannelInboundHandler;
import io.grpc.netty.shaded.io.netty.channel.nio.NioIoHandler;
import io.grpc.netty.shaded.io.netty.channel.socket.SocketChannel;
import io.grpc.netty.shaded.io.netty.channel.group.ChannelGroup;
import io.grpc.netty.shaded.io.netty.channel.group.DefaultChannelGroup;
import io.grpc.netty.shaded.io.netty.channel.socket.nio.NioServerSocketChannel;
import io.grpc.netty.shaded.io.netty.handler.codec.http.FullHttpRequest;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpObjectAggregator;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpServerCodec;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslHandler;
import io.grpc.netty.shaded.io.netty.util.concurrent.GlobalEventExecutor;
import io.modelcontextprotocol.server.McpServer;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.server.McpSyncServer;
import io.modelcontextprotocol.spec.McpSchema;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLEngine;

/**
 * Streamable HTTP MCP at {@code /mcp}, hosted on the same shaded Netty used
 * for gRPC. It listens on the address of its {@link McpHttpSettings}, over
 * HTTPS when they hold a TLS context, and answers 401 to every request that
 * carries none of their bearer tokens when they hold any. Request handling
 * runs on virtual threads. Protocol handlers are the official MCP Java SDK
 * 2.0 {@link McpServer#sync} API.
 */
public final class McpHttpServer implements AutoCloseable {

    /** Streamable HTTP path served by Netty. */
    public static final String ENDPOINT = "/mcp";

    /** Longest wait, in all, for {@link #close()} to stop the connections and event loops. */
    private static final long SHUTDOWN_TIMEOUT_SECONDS = 15;

    private static final System.Logger LOG = System.getLogger(McpHttpServer.class.getName());

    private final Channel channel;
    private final ChannelGroup connections;
    private final EventLoopGroup boss;
    private final EventLoopGroup workers;
    private final McpSyncServer mcp;
    private final int port;

    private McpHttpServer(Channel channel, ChannelGroup connections, EventLoopGroup boss,
            EventLoopGroup workers, McpSyncServer mcp, int port) {
        this.channel = channel;
        this.connections = connections;
        this.boss = boss;
        this.workers = workers;
        this.mcp = mcp;
        this.port = port;
    }

    /**
     * Returns the port Netty actually bound.
     *
     * @return the local listen port, which may differ from the requested port when that was {@code 0}
     */
    public int port() {
        return port;
    }

    /** The address Netty bound. */
    InetSocketAddress address() {
        return (InetSocketAddress) channel.localAddress();
    }

    /**
     * Starts Netty HTTP as {@code settings} say and registers {@code tools}
     * under {@link #ENDPOINT} using the MCP Java SDK {@code sync} API.
     *
     * @param settings the address, the TLS context and the accepted tokens
     * @param name MCP {@code serverInfo} name
     * @param tools MCP tool specifications to expose
     * @return a running server whose {@link #port()} is the bound port
     * @throws IllegalArgumentException when the host of the settings does not resolve
     * @throws Exception if Netty fails to bind
     */
    public static McpHttpServer start(McpHttpSettings settings, String name,
            List<McpServerFeatures.SyncToolSpecification> tools) throws Exception {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(tools, "tools");
        InetSocketAddress address = new InetSocketAddress(settings.host(), settings.port());
        if (address.isUnresolved()) {
            throw new IllegalArgumentException(McpHttpSettings.ENV_HOST + " does not resolve: " + settings.host());
        }
        NettyStreamableServerTransportProvider transport =
                new NettyStreamableServerTransportProvider(ENDPOINT);
        var builder = McpServer.sync(transport)
                .serverInfo(name, "0.1.0")
                .capabilities(McpSchema.ServerCapabilities.builder().tools(true).build());
        for (McpServerFeatures.SyncToolSpecification tool : tools) {
            builder.toolCall(tool.tool(), tool.callHandler());
        }
        McpSyncServer mcp = builder.build();

        EventLoopGroup boss = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        EventLoopGroup workers = new MultiThreadIoEventLoopGroup(2, NioIoHandler.newFactory());
        ChannelGroup connections = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
        try {
            ServerBootstrap bootstrap = new ServerBootstrap()
                    .group(boss, workers)
                    .channel(NioServerSocketChannel.class)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            connections.add(ch);
                            settings.https().ifPresent(tls -> {
                                SSLEngine engine = tls.createSSLEngine();
                                engine.setUseClientMode(false);
                                ch.pipeline().addLast(new SslHandler(engine));
                            });
                            ch.pipeline().addLast(new HttpServerCodec());
                            if (!settings.tokens().isEmpty()) {
                                ch.pipeline().addLast(new BearerTokenHandler(settings.tokens()));
                            }
                            ch.pipeline().addLast(new HttpObjectAggregator(16 * 1024 * 1024));
                            ch.pipeline().addLast(new McpChannelHandler(transport));
                        }
                    });
            Channel channel = bootstrap.bind(address).sync().channel();
            int bound = ((InetSocketAddress) channel.localAddress()).getPort();
            return new McpHttpServer(channel, connections, boss, workers, mcp, bound);
        } catch (Exception e) {
            workers.shutdownGracefully();
            boss.shutdownGracefully();
            mcp.close();
            throw e;
        }
    }

    @Override
    public void close() {
        try {
            mcp.close();
        } catch (Exception ignored) {
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(SHUTDOWN_TIMEOUT_SECONDS);
        try {
            channel.close().syncUninterruptibly();
        } catch (RuntimeException ignored) {
        }
        // The listening channel is closed, so no new connection arrives; the open
        // ones close next. Tool threads can still queue a write, which the
        // stopping event loops reject. No quiet period, both groups stop at
        // once, and the wait is bounded: a loop that does not stop in time is
        // reported, not waited on for good.
        connections.close().awaitUninterruptibly(remainingMillis(deadline));
        workers.shutdownGracefully(0, SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        boss.shutdownGracefully(0, SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        boolean stopped = workers.terminationFuture().awaitUninterruptibly(remainingMillis(deadline))
                & boss.terminationFuture().awaitUninterruptibly(remainingMillis(deadline));
        if (!stopped) {
            LOG.log(System.Logger.Level.WARNING, "MCP server event loops did not stop within {0} s;"
                    + " returning with them still running", SHUTDOWN_TIMEOUT_SECONDS);
        }
    }

    private static long remainingMillis(long deadline) {
        return Math.max(0, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
    }

    /** Whether both event loop groups have terminated. */
    boolean terminated() {
        return workers.isTerminated() && boss.isTerminated();
    }

    /** The accepted connections that are still open. */
    List<Channel> openConnections() {
        return List.copyOf(connections);
    }

    /** The MCP server behind the endpoint. */
    McpSyncServer mcpServer() {
        return mcp;
    }

    private static final class McpChannelHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

        private final NettyStreamableServerTransportProvider transport;

        private McpChannelHandler(NettyStreamableServerTransportProvider transport) {
            this.transport = transport;
        }

        @Override
        protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) {
            FullHttpRequest retained = request.retain();
            Thread.startVirtualThread(() -> {
                try {
                    transport.serve(ctx, retained);
                } catch (RuntimeException e) {
                    ctx.close();
                } finally {
                    retained.release();
                }
            });
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            Runnable close = ctx.channel().attr(NettyStreamableServerTransportProvider.LISTENING_CLOSE)
                    .getAndSet(null);
            if (close != null) {
                // Off the event loop: closing the stream takes its transport's
                // lock, and the event loop must never wait for a lock.
                Thread.startVirtualThread(close);
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            ctx.close();
        }
    }
}

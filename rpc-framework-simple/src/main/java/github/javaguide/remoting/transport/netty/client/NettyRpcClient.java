package github.javaguide.remoting.transport.netty.client;


import github.javaguide.enums.CompressTypeEnum;
import github.javaguide.enums.RpcErrorMessageEnum;
import github.javaguide.enums.SerializationTypeEnum;
import github.javaguide.enums.ServiceDiscoveryEnum;
import github.javaguide.exception.RpcException;
import github.javaguide.extension.ExtensionLoader;
import github.javaguide.factory.SingletonFactory;
import github.javaguide.registry.ServiceDiscovery;
import github.javaguide.registry.zk.UnhealthyServiceRegistry;
import github.javaguide.remoting.constants.RpcConstants;
import github.javaguide.remoting.dto.RpcMessage;
import github.javaguide.remoting.dto.RpcRequest;
import github.javaguide.remoting.dto.RpcResponse;
import github.javaguide.remoting.transport.RpcRequestTransport;
import github.javaguide.remoting.transport.netty.codec.RpcMessageCodec;
import github.javaguide.remoting.transport.netty.codec.RpcMessageFrameDecoder;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.logging.LogLevel;
import io.netty.handler.logging.LoggingHandler;
import io.netty.handler.timeout.IdleStateHandler;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * initialize and close Bootstrap object
 *
 * @author shuang.kou
 * @createTime 2020年05月29日 17:51:00
 */
@Slf4j
public final class NettyRpcClient implements RpcRequestTransport {
    private static final int MAX_RETRY_TIMES = 3;

    private final ServiceDiscovery serviceDiscovery;
    private final UnprocessedRequests unprocessedRequests;
    private final ChannelProvider channelProvider;
    private final Bootstrap bootstrap;
    private final EventLoopGroup eventLoopGroup;

    public NettyRpcClient() {
        eventLoopGroup = new NioEventLoopGroup();
        RpcMessageCodec rpcMessageCodec = new RpcMessageCodec();
        bootstrap = new Bootstrap();
        bootstrap.group(eventLoopGroup)
                .channel(NioSocketChannel.class)
                .handler(new LoggingHandler(LogLevel.INFO))
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        p.addLast(new IdleStateHandler(0, 5, 0, TimeUnit.SECONDS));
                        p.addLast(new RpcMessageFrameDecoder());
                        p.addLast(rpcMessageCodec);
                        p.addLast(new NettyRpcClientHandler());
                    }
                });
        this.serviceDiscovery = ExtensionLoader.getExtensionLoader(ServiceDiscovery.class).getExtension(ServiceDiscoveryEnum.ZK.getName());
        this.unprocessedRequests = SingletonFactory.getInstance(UnprocessedRequests.class);
        this.channelProvider = SingletonFactory.getInstance(ChannelProvider.class);
    }

    public Channel doConnect(InetSocketAddress inetSocketAddress) {
        CompletableFuture<Channel> completableFuture = new CompletableFuture<>();
        bootstrap.connect(inetSocketAddress).addListener((ChannelFutureListener) future -> {
            if (future.isSuccess()) {
                log.info("The client has connected [{}] successful!", inetSocketAddress.toString());
                completableFuture.complete(future.channel());
            } else {
                completableFuture.completeExceptionally(future.cause());
            }
        });
        try {
            return completableFuture.get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new RpcException(RpcErrorMessageEnum.CLIENT_CONNECT_SERVER_FAILURE,
                    "Failed to connect to " + inetSocketAddress + ": " + e.getMessage());
        }
    }

    @Override
    public Object sendRpcRequest(RpcRequest rpcRequest) {
        CompletableFuture<RpcResponse<Object>> resultFuture = null;
        InetSocketAddress inetSocketAddress = null;
        Exception lastException = null;

        for (int retry = 0; retry < MAX_RETRY_TIMES; retry++) {
            try {
                inetSocketAddress = serviceDiscovery.lookupService(rpcRequest);
                Channel channel = getChannel(inetSocketAddress);

                if (!channel.isActive()) {
                    throw new RpcException(RpcErrorMessageEnum.CLIENT_CONNECT_SERVER_FAILURE,
                            "Channel is not active for " + inetSocketAddress);
                }

                resultFuture = new CompletableFuture<>();
                unprocessedRequests.put(rpcRequest.getRequestId(), resultFuture);
                RpcMessage rpcMessage = RpcMessage.builder().data(rpcRequest)
                        .codec(SerializationTypeEnum.HESSIAN.getCode())
                        .compress(CompressTypeEnum.GZIP.getCode())
                        .messageType(RpcConstants.REQUEST_TYPE).build();

                channel.writeAndFlush(rpcMessage).addListener((ChannelFutureListener) future -> {
                    if (future.isSuccess()) {
                        log.info("client send message: [{}]", rpcMessage);
                    } else {
                        future.channel().close();
                        resultFuture.completeExceptionally(future.cause());
                        log.error("Send failed:", future.cause());
                    }
                });
                

                try {
                    return resultFuture.get(30, TimeUnit.SECONDS);
                } catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    if (cause instanceof RpcException) {
                        throw (RpcException) cause;
                    }
                    throw new RuntimeException("rpc request failed," + cause.getMessage());
                }

            } catch (RpcException e) {
                lastException = e;
                if (inetSocketAddress != null && isRetryableConnectError(e)) {
                    UnhealthyServiceRegistry.markUnhealthy(inetSocketAddress);
                    channelProvider.remove(inetSocketAddress);
                    log.warn("Marked unhealthy and retry. Address: [{}], retry: [{}]/[{}]",
                            inetSocketAddress, retry + 1, MAX_RETRY_TIMES);
                    if (resultFuture != null) {
                        unprocessedRequests.remove(rpcRequest.getRequestId());
                    }
                    continue;
                }
                throw e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("rpc request interrupted", e);
            } catch (Exception e) {
                lastException = e;
                if (inetSocketAddress != null) {
                    UnhealthyServiceRegistry.markUnhealthy(inetSocketAddress);
                    channelProvider.remove(inetSocketAddress);
                }
            }
        }

        throw new RuntimeException("rpc request failed after " + MAX_RETRY_TIMES + " retries, last error: "
                + (lastException != null ? lastException.getMessage() : "unknown"));
    }

    private boolean isRetryableConnectError(RpcException e) {
        String msg = e.getMessage();
        if (msg == null) {
            return false;
        }
        return msg.contains("连接") || msg.contains("connect") || msg.contains("Channel")
                || msg.contains("timeout") || msg.contains("超时");
    }

    public Channel getChannel(InetSocketAddress inetSocketAddress) {
        Channel channel = channelProvider.get(inetSocketAddress);
        if (channel == null) {
            channel = doConnect(inetSocketAddress);
            channelProvider.set(inetSocketAddress, channel);
        }
        return channel;
    }

    public void close() {
        eventLoopGroup.shutdownGracefully();
    }
}

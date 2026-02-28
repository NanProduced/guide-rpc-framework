package github.javaguide.remoting.transport.netty.client;


import github.javaguide.enums.CompressTypeEnum;
import github.javaguide.enums.RpcErrorMessageEnum;
import github.javaguide.enums.SerializationTypeEnum;
import github.javaguide.enums.ServiceDiscoveryEnum;
import github.javaguide.exception.RpcException;
import github.javaguide.extension.ExtensionLoader;
import github.javaguide.factory.SingletonFactory;
import github.javaguide.registry.ServiceDiscovery;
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
    private static final int MAX_RETRY_COUNT = 3;
    private final ServiceDiscovery serviceDiscovery;
    private final UnprocessedRequests unprocessedRequests;
    private final ChannelProvider channelProvider;
    private final Bootstrap bootstrap;
    private final EventLoopGroup eventLoopGroup;

    public NettyRpcClient() {
        // initialize resources such as EventLoopGroup, Bootstrap
        eventLoopGroup = new NioEventLoopGroup();
        RpcMessageCodec rpcMessageCodec = new RpcMessageCodec();
        bootstrap = new Bootstrap();
        bootstrap.group(eventLoopGroup)
                .channel(NioSocketChannel.class)
                .handler(new LoggingHandler(LogLevel.INFO))
                //  The timeout period of the connection.
                //  If this time is exceeded or the connection cannot be established, the connection fails.
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        // If no data is sent to the server within 15 seconds, a heartbeat request is sent
                        p.addLast(new IdleStateHandler(0, 5, 0, TimeUnit.SECONDS));
                        // RPCMessageFrame  解码器
                        p.addLast(new RpcMessageFrameDecoder());
                        p.addLast(rpcMessageCodec);
                        p.addLast(new NettyRpcClientHandler());
                    }
                });
        this.serviceDiscovery = ExtensionLoader.getExtensionLoader(ServiceDiscovery.class).getExtension(ServiceDiscoveryEnum.ZK.getName());
        this.unprocessedRequests = SingletonFactory.getInstance(UnprocessedRequests.class);
        this.channelProvider = SingletonFactory.getInstance(ChannelProvider.class);
    }

    /**
     * connect server and get the channel ,so that you can send rpc message to server
     *
     * @param inetSocketAddress server address
     * @return the channel
     */
    public Channel doConnect(InetSocketAddress inetSocketAddress) {
        String address = inetSocketAddress.getHostString() + ":" + inetSocketAddress.getPort();
        CompletableFuture<Channel> completableFuture = new CompletableFuture<>();
        bootstrap.connect(inetSocketAddress).addListener((ChannelFutureListener) future -> {
            if (future.isSuccess()) {
                log.info("The client has connected [{}] successful!", inetSocketAddress.toString());
                serviceDiscovery.clearFailedAddress(address);
                completableFuture.complete(future.channel());
            } else {
                log.error("Failed to connect to [{}]", inetSocketAddress.toString(), future.cause());
                serviceDiscovery.markAddressFailed(address);
                completableFuture.completeExceptionally(
                    new RpcException(RpcErrorMessageEnum.CLIENT_CONNECT_SERVER_FAILURE, 
                        inetSocketAddress.toString()));
            }
        });
        try {
            return completableFuture.get();
        } catch (InterruptedException | ExecutionException e) {
            serviceDiscovery.markAddressFailed(address);
            throw new RpcException(RpcErrorMessageEnum.CLIENT_CONNECT_SERVER_FAILURE, 
                inetSocketAddress.toString() + ": " + e.getMessage());
        }
    }

    @Override
    public Object sendRpcRequest(RpcRequest rpcRequest) {
        return sendRpcRequestWithRetry(rpcRequest, 0);
    }

    private Object sendRpcRequestWithRetry(RpcRequest rpcRequest, int retryCount) {
        if (retryCount >= MAX_RETRY_COUNT) {
            throw new RpcException(RpcErrorMessageEnum.SERVICE_CAN_NOT_BE_FOUND, 
                rpcRequest.getRpcServiceName() + " (all instances unavailable after " + MAX_RETRY_COUNT + " retries)");
        }
        
        CompletableFuture<RpcResponse<Object>> resultFuture = new CompletableFuture<>();
        InetSocketAddress inetSocketAddress = serviceDiscovery.lookupService(rpcRequest);
        String address = inetSocketAddress.getHostString() + ":" + inetSocketAddress.getPort();
        
        Channel channel;
        try {
            channel = getChannel(inetSocketAddress);
        } catch (RpcException e) {
            log.warn("Failed to get channel for [{}], retrying with different instance (attempt {}/{})", 
                address, retryCount + 1, MAX_RETRY_COUNT);
            return sendRpcRequestWithRetry(rpcRequest, retryCount + 1);
        }
        
        if (channel == null || !channel.isActive()) {
            channelProvider.remove(inetSocketAddress);
            serviceDiscovery.markAddressFailed(address);
            log.warn("Channel inactive for [{}], retrying with different instance (attempt {}/{})", 
                address, retryCount + 1, MAX_RETRY_COUNT);
            return sendRpcRequestWithRetry(rpcRequest, retryCount + 1);
        }
        
        unprocessedRequests.put(rpcRequest.getRequestId(), resultFuture);
        RpcMessage rpcMessage = RpcMessage.builder().data(rpcRequest)
                .codec(SerializationTypeEnum.HESSIAN.getCode())
                .compress(CompressTypeEnum.GZIP.getCode())
                .messageType(RpcConstants.REQUEST_TYPE).build();
        
        final String finalAddress = address;
        channel.writeAndFlush(rpcMessage).addListener((ChannelFutureListener) future -> {
            if (future.isSuccess()) {
                log.info("client send message: [{}]", rpcMessage);
            } else {
                future.channel().close();
                channelProvider.remove(inetSocketAddress);
                serviceDiscovery.markAddressFailed(finalAddress);
                resultFuture.completeExceptionally(future.cause());
                log.error("Send failed:", future.cause());
            }
        });
        
        try {
            return resultFuture.get();
        } catch (InterruptedException | ExecutionException e) {
            channelProvider.remove(inetSocketAddress);
            serviceDiscovery.markAddressFailed(finalAddress);
            if (isConnectionRelatedException(e)) {
                log.warn("Connection error for [{}], retrying with different instance (attempt {}/{})", 
                    finalAddress, retryCount + 1, MAX_RETRY_COUNT);
                return sendRpcRequestWithRetry(rpcRequest, retryCount + 1);
            }
            throw new RpcException(RpcErrorMessageEnum.SERVICE_INVOCATION_FAILURE, e.getMessage());
        }
    }

    private boolean isConnectionRelatedException(Exception e) {
        Throwable cause = e.getCause();
        if (cause == null) {
            return false;
        }
        String message = cause.getMessage();
        if (message == null) {
            return false;
        }
        String lowerMessage = message.toLowerCase();
        return lowerMessage.contains("closedchannel") 
            || lowerMessage.contains("connection")
            || lowerMessage.contains("timeout")
            || lowerMessage.contains("refused");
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

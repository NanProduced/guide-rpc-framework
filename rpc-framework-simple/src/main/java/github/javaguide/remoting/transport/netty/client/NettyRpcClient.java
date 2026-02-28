package github.javaguide.remoting.transport.netty.client;


import github.javaguide.enums.CompressTypeEnum;
import github.javaguide.enums.RpcErrorMessageEnum;
import github.javaguide.enums.SerializationTypeEnum;
import github.javaguide.enums.ServiceDiscoveryEnum;
import github.javaguide.exception.RpcException;
import github.javaguide.extension.ExtensionLoader;
import github.javaguide.factory.SingletonFactory;
import github.javaguide.registry.ServiceDiscovery;
import github.javaguide.registry.zk.ZkServiceDiscoveryImpl;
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
import lombok.SneakyThrows;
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
     * @param rpcServiceName rpc service name for marking failed address
     * @return the channel
     * @throws RpcException when connection fails
     */
    public Channel doConnect(InetSocketAddress inetSocketAddress, String rpcServiceName) {
        CompletableFuture<Channel> completableFuture = new CompletableFuture<>();
        bootstrap.connect(inetSocketAddress).addListener((ChannelFutureListener) future -> {
            if (future.isSuccess()) {
                log.info("The client has connected [{}] successful!", inetSocketAddress.toString());
                completableFuture.complete(future.channel());
            } else {
                log.error("Failed to connect to [{}]: {}", inetSocketAddress, future.cause().getMessage());
                completableFuture.completeExceptionally(
                    new RpcException(RpcErrorMessageEnum.CLIENT_CONNECT_SERVER_FAILURE, 
                        inetSocketAddress.toString() + " - " + future.cause().getMessage()));
            }
        });
        try {
            return completableFuture.get();
        } catch (InterruptedException | ExecutionException e) {
            // 连接失败，标记该地址为失效
            ZkServiceDiscoveryImpl.markAddressAsFailed(rpcServiceName, inetSocketAddress);
            // 从channelProvider中移除
            channelProvider.remove(inetSocketAddress);
            throw new RpcException(RpcErrorMessageEnum.CLIENT_CONNECT_SERVER_FAILURE, 
                inetSocketAddress.toString());
        }
    }

    @Override
    public Object sendRpcRequest(RpcRequest rpcRequest) {
        return sendRpcRequestWithRetry(rpcRequest, 0);
    }
    
    /**
     * 带重试机制的RPC请求发送
     * 当连接失败时，会标记失效节点并尝试其他节点
     * 
     * @param rpcRequest rpc请求
     * @param retryCount 当前重试次数
     * @return rpc响应
     * @throws RpcException 当所有节点都不可用时抛出
     */
    private Object sendRpcRequestWithRetry(RpcRequest rpcRequest, int retryCount) {
        if (retryCount > 3) {
            throw new RpcException(RpcErrorMessageEnum.NO_AVAILABLE_SERVICE_INSTANCE, 
                rpcRequest.getRpcServiceName() + " (tried " + retryCount + " times)");
        }
        
        CompletableFuture<RpcResponse<Object>> resultFuture = new CompletableFuture<>();
        InetSocketAddress inetSocketAddress = null;
        Channel channel = null;
        
        try {
            // 1. 获取服务的地址
            inetSocketAddress = serviceDiscovery.lookupService(rpcRequest);
            // 2. 获取channel
            channel = getChannel(inetSocketAddress, rpcRequest.getRpcServiceName());
        } catch (RpcException e) {
            // 连接失败，如果是无可用实例则直接抛出
            if (e.getMessage().contains("无可用服务实例")) {
                throw e;
            }
            // 否则重试
            log.warn("Failed to get channel for [{}], retrying... (attempt {})", 
                rpcRequest.getRpcServiceName(), retryCount + 1);
            return sendRpcRequestWithRetry(rpcRequest, retryCount + 1);
        }
        
        if (channel != null && channel.isActive()) {
            // 3.发送请求
            unprocessedRequests.put(rpcRequest.getRequestId(), resultFuture);
            RpcMessage rpcMessage = RpcMessage.builder().data(rpcRequest)
                    .codec(SerializationTypeEnum.HESSIAN.getCode())
                    .compress(CompressTypeEnum.GZIP.getCode())
                    .messageType(RpcConstants.REQUEST_TYPE).build();
            
            final InetSocketAddress finalAddress = inetSocketAddress;
            channel.writeAndFlush(rpcMessage).addListener((ChannelFutureListener) future -> {
                if (future.isSuccess()) {
                    log.info("client send message: [{}]", rpcMessage);
                } else {
                    future.channel().close();
                    resultFuture.completeExceptionally(future.cause());
                    log.error("Send failed:", future.cause());
                    // 发送失败，标记地址为失效
                    ZkServiceDiscoveryImpl.markAddressAsFailed(rpcRequest.getRpcServiceName(), finalAddress);
                    channelProvider.remove(finalAddress);
                }
            });
        } else {
            // channel不可用，标记地址为失效并重试
            if (inetSocketAddress != null) {
                ZkServiceDiscoveryImpl.markAddressAsFailed(rpcRequest.getRpcServiceName(), inetSocketAddress);
                channelProvider.remove(inetSocketAddress);
            }
            log.warn("Channel is not active for [{}], retrying... (attempt {})", 
                rpcRequest.getRpcServiceName(), retryCount + 1);
            return sendRpcRequestWithRetry(rpcRequest, retryCount + 1);
        }
        
        // 4. 得到响应的结果
        try {
            return resultFuture.get();
        } catch (InterruptedException | ExecutionException e) {
            // 请求失败，可能是连接问题，标记地址为失效并重试
            if (inetSocketAddress != null) {
                ZkServiceDiscoveryImpl.markAddressAsFailed(rpcRequest.getRpcServiceName(), inetSocketAddress);
                channelProvider.remove(inetSocketAddress);
            }
            
            // 检查是否是连接相关的异常
            Throwable cause = e.getCause();
            if (cause instanceof java.nio.channels.ClosedChannelException ||
                cause instanceof io.netty.channel.ConnectTimeoutException ||
                cause instanceof java.net.ConnectException) {
                log.warn("Connection error for [{}], retrying... (attempt {}): {}", 
                    rpcRequest.getRpcServiceName(), retryCount + 1, cause.getMessage());
                return sendRpcRequestWithRetry(rpcRequest, retryCount + 1);
            }
            
            throw new RpcException(RpcErrorMessageEnum.SERVICE_INVOCATION_FAILURE, e.getMessage());
        }
    }

    /**
     * 获取或创建Channel（带服务名，用于RPC请求）
     * 
     * @param inetSocketAddress 服务器地址
     * @param rpcServiceName 服务名，用于连接失败时标记失效节点
     * @return channel
     */
    public Channel getChannel(InetSocketAddress inetSocketAddress, String rpcServiceName) {
        Channel channel = channelProvider.get(inetSocketAddress);
        if (channel == null) {
            channel = doConnect(inetSocketAddress, rpcServiceName);
            channelProvider.set(inetSocketAddress, channel);
        }
        return channel;
    }
    
    /**
     * 获取或创建Channel（用于心跳等场景，不需要服务名）
     * 如果连接不存在则创建，但不处理失效标记逻辑
     * 
     * @param inetSocketAddress 服务器地址
     * @return channel，如果连接失败可能返回null
     */
    public Channel getChannel(InetSocketAddress inetSocketAddress) {
        Channel channel = channelProvider.get(inetSocketAddress);
        if (channel == null) {
            // 尝试连接，但不抛出异常，用于心跳场景
            try {
                channel = doConnectForHeartbeat(inetSocketAddress);
                if (channel != null) {
                    channelProvider.set(inetSocketAddress, channel);
                }
            } catch (Exception e) {
                log.warn("Failed to connect for heartbeat: [{}]", inetSocketAddress);
            }
        }
        return channel;
    }
    
    /**
     * 专为心跳设计的连接方法，失败不抛出异常
     */
    private Channel doConnectForHeartbeat(InetSocketAddress inetSocketAddress) {
        CompletableFuture<Channel> completableFuture = new CompletableFuture<>();
        bootstrap.connect(inetSocketAddress).addListener((ChannelFutureListener) future -> {
            if (future.isSuccess()) {
                log.debug("Heartbeat connection to [{}] successful", inetSocketAddress);
                completableFuture.complete(future.channel());
            } else {
                completableFuture.complete(null);
            }
        });
        try {
            return completableFuture.get();
        } catch (Exception e) {
            return null;
        }
    }

    public void close() {
        eventLoopGroup.shutdownGracefully();
    }
}

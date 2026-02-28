package github.javaguide.registry.zk;

import github.javaguide.enums.LoadBalanceEnum;
import github.javaguide.enums.RpcErrorMessageEnum;
import github.javaguide.exception.RpcException;
import github.javaguide.extension.ExtensionLoader;
import github.javaguide.loadbalance.LoadBalance;
import github.javaguide.registry.ServiceDiscovery;
import github.javaguide.registry.zk.util.CuratorUtils;
import github.javaguide.remoting.dto.RpcRequest;
import github.javaguide.utils.CollectionUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.curator.framework.CuratorFramework;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * service discovery based on zookeeper
 *
 * @author shuang.kou
 * @createTime 2020年06月01日 15:16:00
 */
@Slf4j
public class ZkServiceDiscoveryImpl implements ServiceDiscovery {
    private final LoadBalance loadBalance;
    
    /**
     * 记录失效的节点地址，格式：serviceName@host:port
     * 用于在重试时排除已知的失效节点
     */
    private static final Set<String> FAILED_ADDRESSES = ConcurrentHashMap.newKeySet();

    public ZkServiceDiscoveryImpl() {
        this.loadBalance = ExtensionLoader.getExtensionLoader(LoadBalance.class).getExtension(LoadBalanceEnum.LOADBALANCENEW.getName());
    }

    @Override
    public InetSocketAddress lookupService(RpcRequest rpcRequest) {
        String rpcServiceName = rpcRequest.getRpcServiceName();
        return lookupServiceWithRetry(rpcRequest, rpcServiceName, 0);
    }
    
    /**
     * 带重试机制的服务发现
     * 当连接失败时，会刷新缓存并尝试其他节点
     * 
     * @param rpcRequest rpc请求
     * @param rpcServiceName 服务名
     * @param retryCount 当前重试次数
     * @return 服务地址
     * @throws RpcException 当无可用实例时抛出
     */
    private InetSocketAddress lookupServiceWithRetry(RpcRequest rpcRequest, String rpcServiceName, int retryCount) {
        CuratorFramework zkClient = CuratorUtils.getZkClient();
        List<String> serviceUrlList = CuratorUtils.getChildrenNodes(zkClient, rpcServiceName);
        
        // 过滤掉已知的失效节点
        List<String> availableUrls = filterFailedAddresses(rpcServiceName, serviceUrlList);
        
        if (CollectionUtil.isEmpty(availableUrls)) {
            // 如果所有节点都被标记为失效，尝试刷新缓存
            if (retryCount == 0 && !serviceUrlList.isEmpty()) {
                log.warn("All nodes marked as failed for [{}], refreshing cache and retrying", rpcServiceName);
                // 清除失效标记
                clearFailedAddresses(rpcServiceName, serviceUrlList);
                // 刷新缓存
                serviceUrlList = CuratorUtils.refreshServiceCache(rpcServiceName);
                availableUrls = new ArrayList<>(serviceUrlList);
            }
            
            if (CollectionUtil.isEmpty(availableUrls)) {
                throw new RpcException(RpcErrorMessageEnum.NO_AVAILABLE_SERVICE_INSTANCE, rpcServiceName);
            }
        }
        
        // load balancing
        String targetServiceUrl = loadBalance.selectServiceAddress(availableUrls, rpcRequest);
        log.info("Successfully found the service address:[{}] for [{}]", targetServiceUrl, rpcServiceName);
        String[] socketAddressArray = targetServiceUrl.split(":");
        String host = socketAddressArray[0];
        int port = Integer.parseInt(socketAddressArray[1]);
        return new InetSocketAddress(host, port);
    }
    
    /**
     * 过滤掉已知的失效节点
     */
    private List<String> filterFailedAddresses(String rpcServiceName, List<String> serviceUrlList) {
        if (CollectionUtil.isEmpty(serviceUrlList)) {
            return serviceUrlList;
        }
        List<String> availableUrls = new ArrayList<>();
        for (String url : serviceUrlList) {
            String failedKey = buildFailedKey(rpcServiceName, url);
            if (!FAILED_ADDRESSES.contains(failedKey)) {
                availableUrls.add(url);
            } else {
                log.debug("Skipping failed address [{}] for service [{}]", url, rpcServiceName);
            }
        }
        return availableUrls;
    }
    
    /**
     * 清除指定服务的失效标记
     */
    private void clearFailedAddresses(String rpcServiceName, List<String> serviceUrlList) {
        for (String url : serviceUrlList) {
            FAILED_ADDRESSES.remove(buildFailedKey(rpcServiceName, url));
        }
    }
    
    private String buildFailedKey(String rpcServiceName, String address) {
        return rpcServiceName + "@" + address;
    }
    
    /**
     * 标记节点为失效
     * 当连接失败时调用
     * 
     * @param rpcServiceName 服务名
     * @param inetSocketAddress 失效的地址
     */
    public static void markAddressAsFailed(String rpcServiceName, InetSocketAddress inetSocketAddress) {
        String address = inetSocketAddress.getHostString() + ":" + inetSocketAddress.getPort();
        String failedKey = rpcServiceName + "@" + address;
        FAILED_ADDRESSES.add(failedKey);
        // 同时从ZK缓存中移除
        CuratorUtils.removeServiceAddress(rpcServiceName, address);
        log.warn("Marked address [{}] as failed for service [{}]", address, rpcServiceName);
    }
}

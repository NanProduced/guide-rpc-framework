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

/**
 * service discovery based on zookeeper
 *
 * @author shuang.kou
 * @createTime 2020年06月01日 15:16:00
 */
@Slf4j
public class ZkServiceDiscoveryImpl implements ServiceDiscovery {
    private final LoadBalance loadBalance;

    public ZkServiceDiscoveryImpl() {
        this.loadBalance = ExtensionLoader.getExtensionLoader(LoadBalance.class).getExtension(LoadBalanceEnum.LOADBALANCENEW.getName());
    }

    @Override
    public InetSocketAddress lookupService(RpcRequest rpcRequest) {
        String rpcServiceName = rpcRequest.getRpcServiceName();
        CuratorFramework zkClient = CuratorUtils.getZkClient();
        List<String> serviceUrlList = CuratorUtils.getChildrenNodes(zkClient, rpcServiceName);
        if (serviceUrlList == null) {
            throw new RpcException(RpcErrorMessageEnum.SERVICE_REGISTRY_CONNECT_FAILED, rpcServiceName);
        }
        if (serviceUrlList.isEmpty()) {
            throw new RpcException(RpcErrorMessageEnum.NO_AVAILABLE_SERVICE_INSTANCE, rpcServiceName);
        }
        
        List<String> healthyUrlList = filterHealthyServices(serviceUrlList);
        if (CollectionUtil.isEmpty(healthyUrlList)) {
            log.warn("All service instances are unhealthy, retry with full list: [{}]", serviceUrlList);
            healthyUrlList = serviceUrlList;
        }
        
        String targetServiceUrl = loadBalance.selectServiceAddress(healthyUrlList, rpcRequest);
        log.info("Successfully found the service address:[{}] from candidates:{}", targetServiceUrl, healthyUrlList);
        String[] socketAddressArray = targetServiceUrl.split(":");
        String host = socketAddressArray[0];
        int port = Integer.parseInt(socketAddressArray[1]);
        return new InetSocketAddress(host, port);
    }

    private List<String> filterHealthyServices(List<String> serviceUrlList) {
        List<String> healthyList = new ArrayList<>(serviceUrlList.size());
        for (String url : serviceUrlList) {
            String[] parts = url.split(":");
            InetSocketAddress addr = new InetSocketAddress(parts[0], Integer.parseInt(parts[1]));
            if (!UnhealthyServiceRegistry.isUnhealthy(addr)) {
                healthyList.add(url);
            } else {
                log.debug("Filter unhealthy service address: [{}]", url);
            }
        }
        return healthyList;
    }
}

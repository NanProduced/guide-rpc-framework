package github.javaguide.registry.zk.util;

import github.javaguide.enums.RpcConfigEnum;
import github.javaguide.enums.RpcErrorMessageEnum;
import github.javaguide.exception.RpcException;
import github.javaguide.utils.PropertiesFileUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.curator.RetryPolicy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.curator.framework.recipes.cache.PathChildrenCache;
import org.apache.curator.framework.recipes.cache.PathChildrenCacheEvent;
import org.apache.curator.framework.recipes.cache.PathChildrenCacheListener;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.CreateMode;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Curator(zookeeper client) utils
 *
 * @author shuang.kou
 * @createTime 2020年05月31日 11:38:00
 */
@Slf4j
public final class CuratorUtils {

    private static final int BASE_SLEEP_TIME = 1000;
    private static final int MAX_RETRIES = 3;
    public static final String ZK_REGISTER_ROOT_PATH = "/my-rpc";
    private static final Map<String, List<String>> SERVICE_ADDRESS_MAP = new ConcurrentHashMap<>();
    private static final Set<String> REGISTERED_PATH_SET = ConcurrentHashMap.newKeySet();
    private static final Set<String> WATCHER_REGISTERED_SET = ConcurrentHashMap.newKeySet();
    private static CuratorFramework zkClient;
    private static final String DEFAULT_ZOOKEEPER_ADDRESS = "127.0.0.1:2181";

    private CuratorUtils() {
    }

    /**
     * Create persistent nodes. Unlike temporary nodes, persistent nodes are not removed when the client disconnects
     *
     * @param path node path
     */
    public static void createPersistentNode(CuratorFramework zkClient, String path) {
        try {
            if (REGISTERED_PATH_SET.contains(path) || zkClient.checkExists().forPath(path) != null) {
                log.info("The node already exists. The node is:[{}]", path);
            } else {
                //eg: /my-rpc/github.javaguide.HelloService/127.0.0.1:9999
                zkClient.create().creatingParentsIfNeeded().withMode(CreateMode.PERSISTENT).forPath(path);
                log.info("The node was created successfully. The node is:[{}]", path);
            }
            REGISTERED_PATH_SET.add(path);
        } catch (Exception e) {
            log.error("create persistent node for path [{}] fail", path);
        }
    }

    /**
     * Gets the children under a node
     *
     * @param rpcServiceName rpc service name eg:github.javaguide.HelloServicetest2version1
     * @return All child nodes under the specified node
     * @throws RpcException when service not found or get children nodes failed
     */
    public static List<String> getChildrenNodes(CuratorFramework zkClient, String rpcServiceName) {
        // 先从缓存获取，但缓存可能为空列表，需要检查
        if (SERVICE_ADDRESS_MAP.containsKey(rpcServiceName)) {
            List<String> cached = SERVICE_ADDRESS_MAP.get(rpcServiceName);
            // 缓存为空列表时，尝试重新从ZK获取
            if (cached != null && !cached.isEmpty()) {
                return cached;
            }
        }
        
        String servicePath = ZK_REGISTER_ROOT_PATH + "/" + rpcServiceName;
        try {
            // 确保路径存在
            if (zkClient.checkExists().forPath(servicePath) == null) {
                throw new RpcException(RpcErrorMessageEnum.SERVICE_CAN_NOT_BE_FOUND, rpcServiceName);
            }
            
            List<String> result = zkClient.getChildren().forPath(servicePath);
            // 如果结果为空，返回空列表而不是null，并确保watcher已注册
            if (result == null) {
                result = new ArrayList<>();
            }
            SERVICE_ADDRESS_MAP.put(rpcServiceName, result);
            registerWatcher(rpcServiceName, zkClient);
            return result;
        } catch (RpcException e) {
            throw e;
        } catch (Exception e) {
            log.error("get children nodes for path [{}] fail", servicePath, e);
            throw new RpcException(RpcErrorMessageEnum.SERVICE_CAN_NOT_BE_FOUND, rpcServiceName);
        }
    }

    /**
     * Empty the registry of data
     */
    public static void clearRegistry(CuratorFramework zkClient, InetSocketAddress inetSocketAddress) {
        REGISTERED_PATH_SET.stream().parallel().forEach(p -> {
            try {
                if (p.endsWith(inetSocketAddress.toString())) {
                    zkClient.delete().forPath(p);
                }
            } catch (Exception e) {
                log.error("clear registry for path [{}] fail", p);
            }
        });
        log.info("All registered services on the server are cleared:[{}]", REGISTERED_PATH_SET);
    }

    public static CuratorFramework getZkClient() {
        // check if user has set zk address
        Properties properties = PropertiesFileUtil.readPropertiesFile(RpcConfigEnum.RPC_CONFIG_PATH.getPropertyValue());
        String zookeeperAddress = properties != null && properties.getProperty(RpcConfigEnum.ZK_ADDRESS.getPropertyValue()) != null ? properties.getProperty(RpcConfigEnum.ZK_ADDRESS.getPropertyValue()) : DEFAULT_ZOOKEEPER_ADDRESS;
        // if zkClient has been started, return directly
        if (zkClient != null && zkClient.getState() == CuratorFrameworkState.STARTED) {
            return zkClient;
        }
        // Retry strategy. Retry 3 times, and will increase the sleep time between retries.
        RetryPolicy retryPolicy = new ExponentialBackoffRetry(BASE_SLEEP_TIME, MAX_RETRIES);
        zkClient = CuratorFrameworkFactory.builder()
                // the server to connect to (can be a server list)
                .connectString(zookeeperAddress)
                .retryPolicy(retryPolicy)
                .build();
        zkClient.start();
        try {
            // wait 30s until connect to the zookeeper
            if (!zkClient.blockUntilConnected(30, TimeUnit.SECONDS)) {
                throw new RuntimeException("Time out waiting to connect to ZK!");
            }
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        return zkClient;
    }

    /**
     * Registers to listen for changes to the specified node
     * 使用去重机制避免重复注册watcher
     *
     * @param rpcServiceName rpc service name eg:github.javaguide.HelloServicetest2version
     */
    private static void registerWatcher(String rpcServiceName, CuratorFramework zkClient) throws Exception {
        // 防止重复注册watcher
        if (WATCHER_REGISTERED_SET.contains(rpcServiceName)) {
            return;
        }
        
        String servicePath = ZK_REGISTER_ROOT_PATH + "/" + rpcServiceName;
        PathChildrenCache pathChildrenCache = new PathChildrenCache(zkClient, servicePath, true);
        PathChildrenCacheListener pathChildrenCacheListener = (curatorFramework, pathChildrenCacheEvent) -> {
            // 处理所有类型的子节点变更事件
            PathChildrenCacheEvent.Type eventType = pathChildrenCacheEvent.getType();
            if (eventType == PathChildrenCacheEvent.Type.CHILD_ADDED ||
                eventType == PathChildrenCacheEvent.Type.CHILD_REMOVED ||
                eventType == PathChildrenCacheEvent.Type.CHILD_UPDATED ||
                eventType == PathChildrenCacheEvent.Type.CONNECTION_RECONNECTED) {
                try {
                    List<String> serviceAddresses = curatorFramework.getChildren().forPath(servicePath);
                    if (serviceAddresses == null) {
                        serviceAddresses = new ArrayList<>();
                    }
                    SERVICE_ADDRESS_MAP.put(rpcServiceName, serviceAddresses);
                    log.info("Service address cache updated for [{}], current addresses: {}", rpcServiceName, serviceAddresses);
                } catch (Exception e) {
                    log.error("Failed to update service address cache for [{}]", rpcServiceName, e);
                    // 发生异常时清空缓存，强制下次重新获取
                    SERVICE_ADDRESS_MAP.remove(rpcServiceName);
                }
            } else if (eventType == PathChildrenCacheEvent.Type.CONNECTION_SUSPENDED ||
                       eventType == PathChildrenCacheEvent.Type.CONNECTION_LOST) {
                // 连接断开时清空缓存，避免使用失效节点
                log.warn("ZK connection lost/suspended for [{}], clearing cache", rpcServiceName);
                SERVICE_ADDRESS_MAP.remove(rpcServiceName);
            }
        };
        pathChildrenCache.getListenable().addListener(pathChildrenCacheListener);
        pathChildrenCache.start(PathChildrenCache.StartMode.BUILD_INITIAL_CACHE);
        WATCHER_REGISTERED_SET.add(rpcServiceName);
        log.info("Successfully registered watcher for service [{}]", rpcServiceName);
    }
    /**
     * 创建临时结点
     * */
    public static void createEphemeralNode(CuratorFramework zkClient, String path) {
        try {
            // 创建临时节点（EPHEMERAL 模式）
            String createdPath = zkClient.create()
                    .creatingParentsIfNeeded()
                    .withMode(CreateMode.EPHEMERAL)  // 指定为临时节点
                    .withACL(org.apache.zookeeper.ZooDefs.Ids.OPEN_ACL_UNSAFE)  // 设置ACL
                    .forPath(path, "status:ok".getBytes());  // 指定节点路径和数据
        } catch (Exception e) {
            log.error("创建临时结点失败!", e);
        }
    }
    public static void deleteEphemeralNode(CuratorFramework zkClient, String path) {
        // 方法2：强制删除节点（无论是否有子节点）
        try {
            zkClient.delete().deletingChildrenIfNeeded().forPath(path);
        } catch (Exception e) {
            log.error("删除临时结点：{}失败", path);
        }
    }

    /**
     * 刷新指定服务的地址缓存，强制从ZK重新获取
     * 在连接失败或发现失效节点时调用
     *
     * @param rpcServiceName rpc service name
     * @return 刷新后的服务地址列表
     * @throws RpcException when service not found
     */
    public static List<String> refreshServiceCache(String rpcServiceName) {
        log.info("Refreshing service cache for [{}]", rpcServiceName);
        // 先清除缓存
        SERVICE_ADDRESS_MAP.remove(rpcServiceName);
        // 重新从ZK获取
        CuratorFramework zkClient = getZkClient();
        return getChildrenNodes(zkClient, rpcServiceName);
    }

    /**
     * 从缓存中移除指定地址
     * 当连接失败时调用，避免后续请求继续使用失效地址
     *
     * @param rpcServiceName rpc service name
     * @param address 要移除的地址，格式：host:port
     */
    public static void removeServiceAddress(String rpcServiceName, String address) {
        List<String> addresses = SERVICE_ADDRESS_MAP.get(rpcServiceName);
        if (addresses != null) {
            addresses.remove(address);
            log.info("Removed address [{}] from service [{}] cache, remaining: {}", address, rpcServiceName, addresses);
        }
    }
}

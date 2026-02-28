package github.javaguide.registry.zk.util;

import github.javaguide.enums.RpcConfigEnum;
import github.javaguide.utils.PropertiesFileUtil;
import lombok.extern.slf4j.Slf4j;
import org.apache.curator.RetryPolicy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.curator.framework.recipes.cache.PathChildrenCache;
import org.apache.curator.framework.recipes.cache.PathChildrenCacheListener;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.framework.state.ConnectionStateListener;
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
    private static final long FAILED_ADDRESS_EXPIRE_MS = 60000;
    public static final String ZK_REGISTER_ROOT_PATH = "/my-rpc";
    private static final Map<String, List<String>> SERVICE_ADDRESS_MAP = new ConcurrentHashMap<>();
    private static final Map<String, Long> FAILED_ADDRESS_MAP = new ConcurrentHashMap<>();
    private static final Set<String> REGISTERED_PATH_SET = ConcurrentHashMap.newKeySet();
    private static final Set<String> REGISTERED_WATCHER_SET = ConcurrentHashMap.newKeySet();
    private static volatile boolean connectionStateListenerRegistered = false;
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
     * @return All child nodes under the specified node (excluding failed addresses)
     */
    public static List<String> getChildrenNodes(CuratorFramework zkClient, String rpcServiceName) {
        List<String> result;
        String servicePath = ZK_REGISTER_ROOT_PATH + "/" + rpcServiceName;
        try {
            result = zkClient.getChildren().forPath(servicePath);
            if (result == null || result.isEmpty()) {
                SERVICE_ADDRESS_MAP.remove(rpcServiceName);
                log.warn("Service [{}] has no available nodes, cache cleared", rpcServiceName);
            } else {
                SERVICE_ADDRESS_MAP.put(rpcServiceName, result);
            }
            registerWatcher(rpcServiceName, zkClient);
        } catch (Exception e) {
            SERVICE_ADDRESS_MAP.remove(rpcServiceName);
            log.error("get children nodes for path [{}] fail, cache cleared", servicePath, e);
            result = null;
        }
        return filterAvailableAddresses(result);
    }

    /**
     * Mark an address as failed (unavailable)
     *
     * @param address the failed address in format "host:port"
     */
    public static void markAddressFailed(String address) {
        if (address == null || address.isEmpty()) {
            return;
        }
        FAILED_ADDRESS_MAP.put(address, System.currentTimeMillis());
        log.warn("Address [{}] marked as failed, will be excluded from service discovery", address);
    }

    /**
     * Check if an address is marked as failed
     *
     * @param address the address to check
     * @return true if the address is in failed state and not expired
     */
    public static boolean isAddressFailed(String address) {
        if (address == null || address.isEmpty()) {
            return false;
        }
        Long failedTime = FAILED_ADDRESS_MAP.get(address);
        if (failedTime == null) {
            return false;
        }
        if (System.currentTimeMillis() - failedTime > FAILED_ADDRESS_EXPIRE_MS) {
            FAILED_ADDRESS_MAP.remove(address);
            return false;
        }
        return true;
    }

    /**
     * Remove address from failed list (when connection succeeds)
     *
     * @param address the address to remove from failed list
     */
    public static void clearFailedAddress(String address) {
        if (address != null) {
            FAILED_ADDRESS_MAP.remove(address);
        }
    }

    /**
     * Filter out failed addresses from the list
     *
     * @param addresses original address list
     * @return filtered list excluding failed addresses
     */
    private static List<String> filterAvailableAddresses(List<String> addresses) {
        if (addresses == null || addresses.isEmpty()) {
            return addresses;
        }
        List<String> available = new ArrayList<>();
        for (String addr : addresses) {
            if (!isAddressFailed(addr)) {
                available.add(addr);
            }
        }
        if (available.isEmpty() && !addresses.isEmpty()) {
            log.warn("All addresses are marked as failed, returning original list for retry");
            return addresses;
        }
        return available;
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
        registerConnectionStateListener(zkClient);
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

    private static void registerConnectionStateListener(CuratorFramework client) {
        if (connectionStateListenerRegistered) {
            return;
        }
        ConnectionStateListener connectionStateListener = (curatorFramework, newState) -> {
            if (newState == ConnectionState.LOST || newState == ConnectionState.SUSPENDED) {
                log.warn("ZooKeeper connection {} detected, clearing service cache", newState);
                SERVICE_ADDRESS_MAP.clear();
                REGISTERED_WATCHER_SET.clear();
            } else if (newState == ConnectionState.RECONNECTED) {
                log.info("ZooKeeper reconnected, service cache will be refreshed on next request");
            }
        };
        client.getConnectionStateListenable().addListener(connectionStateListener);
        connectionStateListenerRegistered = true;
    }

    /**
     * Registers to listen for changes to the specified node
     *
     * @param rpcServiceName rpc service name eg:github.javaguide.HelloServicetest2version
     */
    private static void registerWatcher(String rpcServiceName, CuratorFramework zkClient) throws Exception {
        String servicePath = ZK_REGISTER_ROOT_PATH + "/" + rpcServiceName;
        if (REGISTERED_WATCHER_SET.contains(servicePath)) {
            return;
        }
        PathChildrenCache pathChildrenCache = new PathChildrenCache(zkClient, servicePath, true);
        PathChildrenCacheListener pathChildrenCacheListener = (curatorFramework, pathChildrenCacheEvent) -> {
            List<String> serviceAddresses = curatorFramework.getChildren().forPath(servicePath);
            if (serviceAddresses == null || serviceAddresses.isEmpty()) {
                SERVICE_ADDRESS_MAP.remove(rpcServiceName);
                log.warn("Service [{}] nodes removed, cache cleared", rpcServiceName);
            } else {
                SERVICE_ADDRESS_MAP.put(rpcServiceName, serviceAddresses);
                log.info("Service [{}] nodes updated: {}", rpcServiceName, serviceAddresses);
            }
        };
        pathChildrenCache.getListenable().addListener(pathChildrenCacheListener);
        pathChildrenCache.start();
        REGISTERED_WATCHER_SET.add(servicePath);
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
}

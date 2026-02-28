package github.javaguide.registry;

import github.javaguide.extension.SPI;
import github.javaguide.remoting.dto.RpcRequest;

import java.net.InetSocketAddress;

/**
 * service discovery
 *
 * @author shuang.kou
 * @createTime 2020年06月01日 15:16:00
 */
@SPI
public interface ServiceDiscovery {
    /**
     * lookup service by rpcServiceName
     *
     * @param rpcRequest rpc service pojo
     * @return service address
     */
    InetSocketAddress lookupService(RpcRequest rpcRequest);

    /**
     * Mark an address as failed (unavailable)
     *
     * @param address the failed address in format "host:port"
     */
    default void markAddressFailed(String address) {
    }

    /**
     * Remove address from failed list
     *
     * @param address the address to remove from failed list
     */
    default void clearFailedAddress(String address) {
    }
}

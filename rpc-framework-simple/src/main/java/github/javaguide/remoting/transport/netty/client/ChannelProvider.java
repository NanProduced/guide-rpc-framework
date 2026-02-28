package github.javaguide.remoting.transport.netty.client;

import io.netty.channel.Channel;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * store and get Channel object
 *
 * @author shuang.kou
 * @createTime 2020年05月29日 16:36:00
 */
@Slf4j
public class ChannelProvider {

    private final Map<String, Channel> channelMap;

    public ChannelProvider() {
        channelMap = new ConcurrentHashMap<>();
    }

    public Channel get(InetSocketAddress inetSocketAddress) {
        String key = inetSocketAddress.toString();
        // determine if there is a connection for the corresponding address
        if (channelMap.containsKey(key)) {
            Channel channel = channelMap.get(key);
            // if so, determine if the connection is available, and if so, get it directly
            if (channel != null && channel.isActive()) {
                return channel;
            } else {
                channelMap.remove(key);
            }
        }
        return null;
    }

    public void set(InetSocketAddress inetSocketAddress, Channel channel) {
        String key = inetSocketAddress.toString();
        channelMap.put(key, channel);
    }

    public void remove(InetSocketAddress inetSocketAddress) {
        String key = inetSocketAddress.toString();
        Channel removed = channelMap.remove(key);
        if (removed != null) {
            log.info("Removed channel for [{}], channel map size: [{}]", key, channelMap.size());
        }
    }

    public void removeByAddress(String address) {
        String key = "/" + address;
        Channel removed = channelMap.remove(key);
        if (removed != null) {
            try {
                removed.close();
            } catch (Exception e) {
                log.warn("Failed to close channel for [{}]", key);
            }
            log.info("Removed channel for address [{}], channel map size: [{}]", key, channelMap.size());
        }
    }

    public void clear() {
        for (Map.Entry<String, Channel> entry : channelMap.entrySet()) {
            try {
                entry.getValue().close();
            } catch (Exception e) {
                log.warn("Failed to close channel for [{}]", entry.getKey());
            }
        }
        channelMap.clear();
        log.info("All channels cleared");
    }
}

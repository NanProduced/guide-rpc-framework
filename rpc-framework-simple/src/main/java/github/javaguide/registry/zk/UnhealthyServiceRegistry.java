package github.javaguide.registry.zk;

import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Slf4j
public final class UnhealthyServiceRegistry {

    private static final long DEFAULT_RECOVERY_INTERVAL_MS = 30000;
    private static final long UNHEALTHY_EXPIRE_MS = 60000;

    private static final Map<String, Long> UNHEALTHY_ADDRESSES = new ConcurrentHashMap<>();
    private static final ScheduledExecutorService SCHEDULER = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "unhealthy-service-recovery");
        t.setDaemon(true);
        return t;
    });

    static {
        SCHEDULER.scheduleAtFixedRate(UnhealthyServiceRegistry::recover,
                DEFAULT_RECOVERY_INTERVAL_MS, DEFAULT_RECOVERY_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    private UnhealthyServiceRegistry() {
    }

    public static void markUnhealthy(InetSocketAddress address) {
        if (address == null) {
            return;
        }
        String key = addressToString(address);
        UNHEALTHY_ADDRESSES.put(key, System.currentTimeMillis());
        log.warn("Mark service address as unhealthy: [{}]", key);
    }

    public static boolean isUnhealthy(InetSocketAddress address) {
        if (address == null) {
            return false;
        }
        String key = addressToString(address);
        Long timestamp = UNHEALTHY_ADDRESSES.get(key);
        if (timestamp == null) {
            return false;
        }
        long age = System.currentTimeMillis() - timestamp;
        return age < UNHEALTHY_EXPIRE_MS;
    }

    public static void recover(InetSocketAddress address) {
        if (address == null) {
            return;
        }
        String key = addressToString(address);
        Long removed = UNHEALTHY_ADDRESSES.remove(key);
        if (removed != null) {
            log.info("Recovered unhealthy service address: [{}]", key);
        }
    }

    private static void recover() {
        try {
            long now = System.currentTimeMillis();
            Iterator<Map.Entry<String, Long>> iterator = UNHEALTHY_ADDRESSES.entrySet().iterator();
            while (iterator.hasNext()) {
                Map.Entry<String, Long> entry = iterator.next();
                long age = now - entry.getValue();
                if (age >= UNHEALTHY_EXPIRE_MS) {
                    iterator.remove();
                    log.info("Auto recovered unhealthy service address after timeout: [{}]", entry.getKey());
                }
            }
        } catch (Exception e) {
            log.error("Error during unhealthy service recovery", e);
        }
    }

    private static String addressToString(InetSocketAddress address) {
        return address.getHostString() + ":" + address.getPort();
    }
}

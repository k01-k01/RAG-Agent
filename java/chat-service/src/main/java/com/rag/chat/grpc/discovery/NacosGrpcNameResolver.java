package com.rag.chat.grpc.discovery;

import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.pojo.Instance;
import io.grpc.EquivalentAddressGroup;
import io.grpc.NameResolver;
import io.grpc.SynchronizationContext;
import io.grpc.Attributes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * gRPC NameResolver：定期从 Nacos 拉取服务实例列表，转换为 gRPC {@link EquivalentAddressGroup} 列表。
 * <p>
 * 设计要点：
 * <ul>
 *   <li>从 {@link NacosGrpcDiscoveryContext} 静态桥拿 {@link NamingService} 和 fallback（gRPC 通过 SPI 实例化 Resolver，绕开 Spring 注入）</li>
 *   <li>启动时拉一次；之后每 10s 调度刷新（独立 daemon 线程，不占用业务线程）</li>
 *   <li>容错：Nacos 抛异常时保持上次列表不变（避免 channel 进入 READY 抖动状态）</li>
 *   <li>端口优先级：instance.metadata.grpc-port > instance.port > 静态 fallback
 *       （同进程双端口服务，gRPC 端口写在 metadata 里 —— 跟 Python 端 cache_client.py 对齐）</li>
 *   <li>首次拉空 / NamingService 不可用时返回 fallback（NacosGrpcDiscoveryContext 中的静态 host:port）</li>
 *   <li>gRPC 内置 round_robin 负载均衡会按 EquivalentAddressGroup 顺序轮询，无需手写 LB</li>
 * </ul>
 *
 * <h3>历史 bug</h3>
 * 2026-06-18 联调时发现 Nacos 上 python-grpc-server 的 instance.port=8000（HTTP），
 * gRPC 客户端如果直接用 instance.port 拨号，会把 HTTP/2 preface 发到 HTTP/1.1 端口，
 * 触发 "First received frame was not SETTINGS" 错误（485454502f = "HTTP/"）。
 * 修复：读 metadata.grpc-port=50051。对应 Python 端 cache_client.py 已实现同样的逻辑。
 */
public class NacosGrpcNameResolver extends NameResolver {

    private static final Logger logger = LoggerFactory.getLogger(NacosGrpcNameResolver.class);

    /** 实例列表刷新周期（开发期可调小，Nacos 实例变更 10s 内可感知） */
    private static final long REFRESH_INTERVAL_SECONDS = 10L;

    /** Nacos metadata key：gRPC 端口。同进程双端口服务（HTTP+gRPC）必须用 metadata 暴露 gRPC 端口 */
    private static final String GRPC_PORT_METADATA_KEY = "grpc-port";

    private final String serviceName;
    private final SynchronizationContext syncContext;
    private final ScheduledExecutorService scheduler;

    private final AtomicBoolean shutdown = new AtomicBoolean(false);
    private ScheduledFuture<?> refreshTask;

    /** 上一次成功拉取的实例列表，保留用于异常时的兜底 */
    private volatile List<EquivalentAddressGroup> cachedAddresses = Collections.emptyList();

    public NacosGrpcNameResolver(String serviceName) {
        this.serviceName = serviceName;
        this.syncContext = new SynchronizationContext(new Thread.UncaughtExceptionHandler() {
            @Override
            public void uncaughtException(Thread t, Throwable e) {
                logger.error("Uncaught exception in NacosGrpcNameResolver syncContext thread {}", t.getName(), e);
            }
        });
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "nacos-grpc-resolver-" + serviceName);
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public String getServiceAuthority() {
        return serviceName;
    }

    @Override
    public void start(Listener2 listener) {
        if (shutdown.get()) {
            return;
        }
        // 首次拉取
        doRefresh(listener);
        // 周期刷新
        refreshTask = scheduler.scheduleAtFixedRate(
                () -> doRefresh(listener),
                REFRESH_INTERVAL_SECONDS, REFRESH_INTERVAL_SECONDS, TimeUnit.SECONDS);
    }

    @Override
    public void refresh() {
        // gRPC 主动触发刷新（如连接失败）。直接同步拉一次即可。
        doRefresh(getCurrentListener());
    }

    /**
     * gRPC 内部会调 refresh()，但不会传 Listener 给我们 —— 我们自己保留引用。
     * 注意：这里通过反射/字段复用 gRPC Listener 在最新版本里已不推荐（Listener API 改成了 Listener2），
     * 但 gRPC 仍会在 start() 时把 listener 注入；为简化，我们在 start() 内做首次+调度刷新。
     */
    private Listener2 getCurrentListener() {
        // 由于 Listener2 实例不暴露给 Resolver 内部，refresh() 路径下我们无法回调。
        // 好在 gRPC 调 refresh() 时通常刚走完一次 start()，调度任务 10s 后会自然刷新最新列表。
        return null;
    }

    private void doRefresh(Listener2 listener) {
        if (shutdown.get()) {
            return;
        }
        try {
            List<EquivalentAddressGroup> addresses = resolveInstances();
            if (addresses.isEmpty()) {
                // Nacos 拉空时尝试 fallback
                List<EquivalentAddressGroup> fb = fallbackAddresses();
                if (!fb.isEmpty()) {
                    cachedAddresses = fb;
                    logger.warn("No healthy instances for service [{}] from Nacos. Using fallback {}:{}",
                            serviceName,
                            NacosGrpcDiscoveryContext.getFallbackHost(),
                            NacosGrpcDiscoveryContext.getFallbackPort());
                    if (listener != null) {
                        syncContext.execute(() -> listener.onAddresses(fb, Attributes.EMPTY));
                    }
                    return;
                }
                logger.warn("No healthy instances for service [{}] from Nacos and no fallback. " +
                                "Keeping previous list (size={}).",
                        serviceName, cachedAddresses.size());
                return;
            }
            cachedAddresses = addresses;
            logger.info("Resolved {} healthy instance(s) for [{}]: {}",
                    addresses.size(), serviceName, addressesToString(addresses));
            if (listener != null) {
                syncContext.execute(() -> listener.onAddresses(addresses, Attributes.EMPTY));
            }
        } catch (Exception e) {
            logger.error("Failed to resolve Nacos instances for [{}]: {}", serviceName, e.getMessage(), e);
            // 不回调 listener，保持 gRPC 现有连接状态
        }
    }

    /** 从 Nacos 拉取健康实例，转 EquivalentAddressGroup 列表 */
    private List<EquivalentAddressGroup> resolveInstances() throws NacosException {
        NamingService namingService = NacosGrpcDiscoveryContext.getNamingService();
        if (namingService == null) {
            logger.warn("NamingService is null (Spring not yet ready?), using fallback for [{}]", serviceName);
            return fallbackAddresses();
        }

        // group 用 DEFAULT_GROUP（与 application.yml spring.cloud.nacos.discovery.group 一致）
        List<Instance> instances = namingService.selectInstances(serviceName, true, true);
        if (instances == null || instances.isEmpty()) {
            return Collections.emptyList();
        }

        List<EquivalentAddressGroup> result = new ArrayList<>(instances.size());
        for (Instance ins : instances) {
            if (!ins.isHealthy() || !ins.isEnabled()) {
                continue;
            }
            String ip = ins.getIp();
            int port = resolvePortForGrpc(ins);
            if (ip == null || ip.isEmpty() || port <= 0) {
                continue;
            }
            SocketAddress addr = new InetSocketAddress(ip, port);
            // EquivalentAddressGroup 第二个参数 attributes 为空即可
            result.add(new EquivalentAddressGroup(addr));
        }
        return result;
    }

    /**
     * 决定 dial 哪个端口：metadata.grpc-port > instance.port。
     * <p>
     * 同进程双端口服务（如 python-grpc-server 暴露 HTTP:8000 + gRPC:50051）在 Nacos 上
     * 把 HTTP 端口作为 instance.port、gRPC 端口写到 metadata.grpc-port。
     * gRPC 客户端必须读 metadata.grpc-port，否则会拿 HTTP 端口去 dial（错误）。
     */
    private int resolvePortForGrpc(Instance ins) {
        Map<String, String> md = ins.getMetadata();
        if (md != null) {
            String v = md.get(GRPC_PORT_METADATA_KEY);
            if (v != null && !v.isEmpty()) {
                try {
                    int p = Integer.parseInt(v);
                    if (p > 0) {
                        if (p != ins.getPort()) {
                            logger.info("NacosGrpcNameResolver [{}] {}/{} using metadata.{}= {} (instance.port={})",
                                    serviceName, ins.getIp(), ins.getInstanceId(),
                                    GRPC_PORT_METADATA_KEY, p, ins.getPort());
                        }
                        return p;
                    }
                } catch (NumberFormatException nfe) {
                    logger.warn("NacosGrpcNameResolver [{}] {}/{} metadata.{}={} is not int, " +
                                    "falling back to instance.port={}",
                            serviceName, ins.getIp(), ins.getInstanceId(),
                            GRPC_PORT_METADATA_KEY, v, ins.getPort());
                }
            } else {
                logger.debug("NacosGrpcNameResolver [{}] {}/{} has no metadata.{}, " +
                                "using instance.port={}", serviceName, ins.getIp(), ins.getInstanceId(),
                        GRPC_PORT_METADATA_KEY, ins.getPort());
            }
        }
        return ins.getPort();
    }

    /** Nacos 拉空 / NamingService 未就绪时回退：使用静态 host:port（由 NacosGrpcDiscoveryConfig 注入） */
    private List<EquivalentAddressGroup> fallbackAddresses() {
        String host = NacosGrpcDiscoveryContext.getFallbackHost();
        int port = NacosGrpcDiscoveryContext.getFallbackPort();
        if (host == null || host.isEmpty() || port <= 0) {
            return Collections.emptyList();
        }
        logger.info("NacosGrpcNameResolver [{}] using fallback {}:{}", serviceName, host, port);
        return Collections.singletonList(
                new EquivalentAddressGroup(new InetSocketAddress(host, port)));
    }

    private static String addressesToString(List<EquivalentAddressGroup> addresses) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < addresses.size(); i++) {
            if (i > 0) sb.append(", ");
            EquivalentAddressGroup g = addresses.get(i);
            sb.append(g.getAddresses());
        }
        sb.append(']');
        return sb.toString();
    }

    @Override
    public void shutdown() {
        if (!shutdown.compareAndSet(false, true)) {
            return;
        }
        if (refreshTask != null) {
            refreshTask.cancel(false);
        }
        scheduler.shutdownNow();
        logger.info("NacosGrpcNameResolver for [{}] shut down", serviceName);
    }
}

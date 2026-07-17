package com.rag.gateway.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.cloud.gateway.event.RefreshRoutesEvent;
import org.springframework.cloud.gateway.route.RouteDefinition;
import org.springframework.cloud.gateway.route.RouteDefinitionLocator;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 启动时主动预热 lb:// 路由。
 * <p>
 * 背景：Spring Cloud LoadBalancer 默认懒加载 —— 只在第一次收到路由请求时才通过
 * Nacos client 拉取/订阅上游服务。第一波请求因此返回 503
 * "Unable to find instance for X"，需要等下一次推送才恢复。
 * <p>
 * 行为：
 * <ol>
 *   <li>ApplicationReadyEvent 触发时遍历所有 lb:// 路由，
 *       同步阻塞调 {@link ReactorServiceInstanceLoadBalancer#choose}，触发 SCB → Nacos 的实例拉取与订阅。
 *       此时 Nacos 推送可能未到，本方法只保证订阅关系建立，实例列表可能仍为空，
 *       因此做 1.5s/3s 退避重试，最长 ~7s（覆盖 Nacos client 首次连接+首次同步拉取）。</li>
 *   <li>之后每 30s 巡检一次 lb 路由的实例数（用于可观测性 & 极少数情况下重连后订阅丢失的回填）。
 *       若连续 3 次巡检发现实例数低于历史峰值，触发一次主动 choose()。</li>
 * </ol>
 * <p>
 * 对应 issue：2026-06-17 联调发现 Gateway 启动时只注册了自己，没订阅 document-service /
 * chat-service，首次路由 503。修复后回切到 lb:// 路由。
 */
@Component
public class GatewayRouteWarmup {

    private static final Logger log = LoggerFactory.getLogger(GatewayRouteWarmup.class);

    /** 单次 choose() 超时（避免 Nacos 慢时阻塞 Spring 启动完成事件太长时间） */
    private static final Duration CHOOSE_TIMEOUT = Duration.ofSeconds(2);
    /** 预热阶段总重试窗口（覆盖 Nacos 首次同步拉取 + 推送到达） */
    private static final Duration WARMUP_WINDOW = Duration.ofSeconds(7);
    /** 巡检周期：每 30s 看一次实例数 */
    private static final long INSPECT_INTERVAL_MS = 30_000L;
    /** 巡检发现掉实例时，连续多少次才回填（避免抖动） */
    private static final int MISSING_THRESHOLD = 3;

    private final RouteDefinitionLocator routeDefinitionLocator;
    private final DiscoveryClient discoveryClient;

    /**
     * 预热白名单：只对这两个 Java 上游做启动预热。
     * python-grpc-server 不在白名单 —— 它由 chat-service 内部用自定义 gRPC NameResolver 解析，
     * 不经 Gateway 的 lb:// 路径；同时 Python 端在 Nacos 中可能存在推送延迟，启动时硬拉会卡住 ApplicationReady。
     */
    private static final java.util.Set<String> WARMUP_ALLOWLIST = java.util.Set.of(
            "document-service",
            "chat-service"
    );

    /** 每个 lb 服务的历史峰值实例数（用于巡检"突然少实例"判定） */
    private final ConcurrentHashMap<String, Integer> peakInstanceCount = new ConcurrentHashMap<>();
    /** 每个 lb 服务连续掉实例次数 */
    private final ConcurrentHashMap<String, AtomicInteger> missingStreak = new ConcurrentHashMap<>();

    public GatewayRouteWarmup(RouteDefinitionLocator routeDefinitionLocator,
                              DiscoveryClient discoveryClient) {
        this.routeDefinitionLocator = routeDefinitionLocator;
        this.discoveryClient = discoveryClient;
    }

    /** 启动完成后做一次预热（带 1.5s/3s 退避） */
    @EventListener(ApplicationReadyEvent.class)
    public void warmupOnStart() {
        List<String> lbServices = listLbServices();
        if (lbServices.isEmpty()) {
            log.info("[warmup] no lb:// routes found, nothing to warm up");
            return;
        }
        log.info("[warmup] starting, lb services to warm: {}", lbServices);

        long deadline = System.currentTimeMillis() + WARMUP_WINDOW.toMillis();
        long[] backoffs = {0L, 1_500L, 3_000L};
        int attempt = 0;
        while (System.currentTimeMillis() < deadline && attempt < backoffs.length) {
            long sleep = backoffs[attempt++];
            if (sleep > 0) {
                try {
                    Thread.sleep(sleep);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            int resolved = 0;
            for (String svc : lbServices) {
                if (chooseOnce(svc)) {
                    resolved++;
                }
            }
            int total = lbServices.size();
            log.info("[warmup] attempt {}/{}: resolved {}/{} lb services",
                    attempt, backoffs.length, resolved, total);
            if (resolved == total) {
                log.info("[warmup] all lb services have instances, done");
                return;
            }
        }
        log.warn("[warmup] finished but some lb services still have no instances; " +
                        "first request may still 503. Check Nacos console for {}",
                lbServices);
    }

    /**
     * 巡检：每 30s 看看 lb 服务实例数；若连续 MISSING_THRESHOLD 次都低于历史峰值，
     * 触发一次主动 choose() 重建订阅。
     * 主要为"chat-service 重启后 Nacos 推送丢失"这类长尾场景兜底。
     */
    @Scheduled(fixedDelay = INSPECT_INTERVAL_MS, initialDelay = INSPECT_INTERVAL_MS)
    public void inspectLbServices() {
        for (String svc : listLbServices()) {
            int current;
            try {
                List<ServiceInstance> ins = discoveryClient.getInstances(svc);
                current = ins == null ? 0 : ins.size();
            } catch (Exception e) {
                log.debug("[inspect] {} getInstances failed: {}", svc, e.getMessage());
                continue;
            }
            int peak = peakInstanceCount.merge(svc, current, Math::max);
            if (current < peak) {
                int streak = missingStreak
                        .computeIfAbsent(svc, k -> new AtomicInteger(0))
                        .incrementAndGet();
                if (streak >= MISSING_THRESHOLD) {
                    log.warn("[inspect] {} instance count {} < peak {}, missing {} times in a row, " +
                                    "re-warming via choose()", svc, current, peak, streak);
                    chooseOnce(svc);
                    // 重置 streak：本次主动干预后给一个新起点
                    missingStreak.get(svc).set(0);
                }
            } else {
                // 持平或增长 → 重置 streak
                AtomicInteger s = missingStreak.get(svc);
                if (s != null) s.set(0);
            }
        }
    }

    /** 强制刷新 Gateway 路由（监听 RefreshRoutesEvent 即可，不需主动 publish） */
    @EventListener(RefreshRoutesEvent.class)
    public void onRouteRefresh() {
        // 路由刷新（dynamic route）时同步重置历史峰值与 streak
        peakInstanceCount.clear();
        missingStreak.clear();
        log.info("[warmup] route refresh detected, reset peak/streak maps");
    }

    private List<String> listLbServices() {
        Flux<RouteDefinition> definitions = routeDefinitionLocator.getRouteDefinitions();
        return definitions
                .filter(rd -> {
                    String scheme = rd.getUri() == null ? "" : rd.getUri().getScheme();
                    if (!"lb".equalsIgnoreCase(scheme)) {
                        return false;
                    }
                    // 只预热白名单内的服务（见 WARMUP_ALLOWLIST 注释）
                    return WARMUP_ALLOWLIST.contains(rd.getUri().getHost());
                })
                .map(rd -> rd.getUri().getHost())
                .distinct()
                .collectList()
                .block(Duration.ofSeconds(5));
    }

    /**
     * 触发一次 Nacos 同步拉取；返回是否拿到至少一个实例。
     * <p>
     * NacosDiscoveryClient.getInstances() 内部会调用 Nacos NamingService.selectInstances()，
     * 这等价于"立即拉一次健康实例 + 触发订阅"——比走 SCB 的 choose() 更轻量（不消费 reactive 配额），
     * 也避免 LoadBalancerClientFactory.getInstance() 的泛型兼容问题。
     */
    private boolean chooseOnce(String serviceId) {
        try {
            List<ServiceInstance> instances = discoveryClient.getInstances(serviceId);
            int current = instances == null ? 0 : instances.size();
            if (current > 0) {
                peakInstanceCount.merge(serviceId, current, Math::max);
                ServiceInstance first = instances.get(0);
                log.info("[warmup] resolve({}) -> {}:{} (size={})",
                        serviceId, first.getHost(), first.getPort(), current);
                return true;
            }
            log.debug("[warmup] resolve({}) returned 0 instances (not ready yet)", serviceId);
            return false;
        } catch (Exception e) {
            log.debug("[warmup] resolve({}) failed: {}", serviceId, e.getMessage());
            return false;
        }
    }

    private int safeGetInstanceCount(String serviceId) {
        try {
            List<ServiceInstance> ins = discoveryClient.getInstances(serviceId);
            return ins == null ? 0 : ins.size();
        } catch (Exception e) {
            return 0;
        }
    }
}
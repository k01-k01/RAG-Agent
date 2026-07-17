package com.rag.chat.grpc.discovery;

import com.alibaba.nacos.api.naming.NamingService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 静态桥：把 Spring 容器内的 {@link NamingService} 和静态 fallback host/port
 * 暴露给 gRPC {@link io.grpc.NameResolver}（后者由 gRPC SPI 实例化，绕开 Spring 注入）。
 * <p>
 * 由 {@link NacosGrpcDiscoveryConfig} 在 Spring 启动阶段完成填充。
 */
public final class NacosGrpcDiscoveryContext {

    private static final Logger logger = LoggerFactory.getLogger(NacosGrpcDiscoveryContext.class);

    private static volatile NamingService namingService;
    private static volatile String fallbackHost = "localhost";
    private static volatile int fallbackPort = 50051;

    private NacosGrpcDiscoveryContext() {
    }

    public static void setNamingService(NamingService ns) {
        namingService = ns;
        logger.info("Nacos NamingService registered for gRPC NameResolver: {}",
                ns == null ? "null" : ns.getClass().getSimpleName());
    }

    public static NamingService getNamingService() {
        return namingService;
    }

    public static void setFallback(String host, int port) {
        fallbackHost = host;
        fallbackPort = port;
        logger.info("NacosGrpcDiscoveryContext fallback set: {}:{}", host, port);
    }

    public static String getFallbackHost() {
        return fallbackHost;
    }

    public static int getFallbackPort() {
        return fallbackPort;
    }
}

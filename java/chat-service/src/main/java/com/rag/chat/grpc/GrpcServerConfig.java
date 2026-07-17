package com.rag.chat.grpc;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;

/**
 * 启动 chat-service 内的 gRPC server（监听 :50052，供 Python → Java 调用）。
 * <p>
 * 由配置 {@code grpc.server.enabled} 控制是否启动，默认 true；
 * 关闭时 chat-service 仅保留 HTTP 端点，便于在不能跑 gRPC 的环境下临时降级。
 */
@Configuration
@ConditionalOnProperty(name = "grpc.server.enabled", havingValue = "true", matchIfMissing = true)
public class GrpcServerConfig {

    private static final Logger logger = LoggerFactory.getLogger(GrpcServerConfig.class);

    @Value("${grpc.server.port:50052}")
    private int port;

    /**
     * 用 initMethod/destroyMethod 让 Spring 容器管理 gRPC server 的生命周期：
     * - 应用启动时调用 start()
     * - 应用关闭时调用 shutdownNow()
     */
    @Bean(initMethod = "start", destroyMethod = "shutdownNow")
    public Server grpcServer(CacheServiceImpl cacheServiceImpl) throws IOException {
        logger.info("Starting gRPC server on port {}", port);
        return NettyServerBuilder.forPort(port)
                // keepalive：与 chat-service 调用 Python 时的客户端 keepalive 对齐
                .keepAliveTime(60, java.util.concurrent.TimeUnit.SECONDS)
                .keepAliveTimeout(20, java.util.concurrent.TimeUnit.SECONDS)
                // permitKeepAliveTime：允许客户端以短于 gRPC 默认 5 分钟的间隔发 ping。
                // Python → Java gRPC 通道（CacheGrpcClient）每 60s 发一次 keepalive ping，
                // 不配此参数会导致 Java 端发 GOAWAY ENHANCE_YOUR_CALM too_many_pings 断开连接，
                // 进而引爆 Python 进程内 Nacos 心跳中断 → Nacos 15s 后清掉 ephemeral 实例。
                .permitKeepAliveTime(10, java.util.concurrent.TimeUnit.SECONDS)
                .addService(cacheServiceImpl)
                .build();
    }
}

package com.rag.chat.grpc.discovery;

import io.grpc.NameResolver;
import io.grpc.NameResolverProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;

/**
 * gRPC {@link NameResolverProvider}，scheme = "nacos"。
 * <p>
 * 用法：{@code ManagedChannelBuilder.forTarget("nacos://python-grpc-server")} 即可使用本 Resolver。
 * <p>
 * 本 Resolver 通过 Nacos NamingService 拉取服务 {@code python-grpc-server} 的健康实例列表，
 * 每 10s 刷新一次；gRPC 客户端内置 round_robin 负载均衡会自动在实例间轮询。
 * <p>
 * SPI 注册：{@code META-INF/services/io.grpc.NameResolverProvider}
 *
 * <h3>配置</h3>
 * 启动时需在 Spring 容器内提供：
 * <ul>
 *   <li>{@link com.alibaba.nacos.api.naming.NacosNamingService} Bean（spring-cloud-starter-alibaba-nacos-discovery 自动注入）</li>
 *   <li>{@code python.grpc.host} / {@code python.grpc.port} fallback（application.yml 已有）</li>
 * </ul>
 *
 * <h3>已知限制</h3>
 * 解析 {@code nacos://service-name} 形式时，service-name 不含路径/端口。
 * 暂不支持 {@code nacos://service-name?group=DEFAULT_GROUP&namespace=public} 形式的 query 参数，
 * group/namespace 走全局 Nacos Discovery 配置。
 */
public class NacosGrpcNameResolverProvider extends NameResolverProvider {

    private static final Logger logger = LoggerFactory.getLogger(NacosGrpcNameResolverProvider.class);

    /** 自定义 scheme：forTarget("nacos://xxx") 命中本 Provider */
    public static final String SCHEME = "nacos";

    /** 解析时，URI 形如 nacos://python-grpc-server → authority = "python-grpc-server" 即 service name */
    @Override
    public String getDefaultScheme() {
        return SCHEME;
    }

    @Override
    protected boolean isAvailable() {
        return true;
    }

    @Override
    protected int priority() {
        // 0 表示默认；正数表示优先于默认（DNS）；负数表示优先级更低
        return 5;
    }

    @Override
    public NameResolver newNameResolver(URI targetUri, io.grpc.NameResolver.Args args) {
        if (!SCHEME.equals(targetUri.getScheme())) {
            logger.warn("Unexpected scheme for NacosGrpcNameResolverProvider: {}", targetUri.getScheme());
            return null;
        }
        // URI 形式：nacos://python-grpc-server （无 path / 无 port）
        String serviceName = targetUri.getAuthority();
        if (serviceName == null || serviceName.isEmpty()) {
            logger.error("Nacos service name is empty in URI: {}", targetUri);
            return null;
        }
        logger.info("Creating NacosGrpcNameResolver for service: {}", serviceName);
        return new NacosGrpcNameResolver(serviceName);
    }

    @Override
    public String toString() {
        return "NacosGrpcNameResolverProvider{scheme=" + SCHEME + "}";
    }
}

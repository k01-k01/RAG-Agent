package com.rag.chat.grpc.discovery;

import com.alibaba.nacos.api.NacosFactory;
import com.alibaba.nacos.api.PropertyKeyConst;
import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingService;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;

import java.util.Properties;

/**
 * Spring 启动钩子：
 * <ol>
 *   <li>用 nacos-client 直接构造 {@link NamingService}（不依赖 SCA 是否暴露 Bean）</li>
 *   <li>把 NamingService 与 fallback host:port 填到 {@link NacosGrpcDiscoveryContext} 静态桥</li>
 *   <li>应用关闭时优雅 shutdown</li>
 * </ol>
 * <p>
 * 仅在 {@code chat.client.protocol=grpc} 时激活；http 模式不需要 NameResolver。
 * <p>
 * 关于 server-addr：本类不强制从 spring.cloud.nacos.discovery.server-addr 读（解耦）。
 * 通过本服务的 {@code nacos.client.server-addr} 配置，默认 localhost:8848。
 */
@Configuration
@ConditionalOnProperty(name = "chat.client.protocol", havingValue = "grpc")
public class NacosGrpcDiscoveryConfig {

    private static final Logger logger = LoggerFactory.getLogger(NacosGrpcDiscoveryConfig.class);

    @Value("${nacos.client.server-addr:localhost:8848}")
    private String serverAddr;

    @Value("${nacos.client.namespace:public}")
    private String namespace;

    @Value("${nacos.client.username:}")
    private String username;

    @Value("${nacos.client.password:}")
    private String password;

    @Value("${python.grpc.host:localhost}")
    private String fallbackHost;

    @Value("${python.grpc.port:50051}")
    private int fallbackPort;

    private NamingService namingService;

    @PostConstruct
    public void init() {
        NacosGrpcDiscoveryContext.setFallback(fallbackHost, fallbackPort);
        try {
            Properties props = new Properties();
            props.put(PropertyKeyConst.SERVER_ADDR, serverAddr);
            props.put(PropertyKeyConst.NAMESPACE, namespace);
            if (username != null && !username.isEmpty()) {
                props.put(PropertyKeyConst.USERNAME, username);
                props.put(PropertyKeyConst.PASSWORD, password);
            }
            this.namingService = NacosFactory.createNamingService(props);
            NacosGrpcDiscoveryContext.setNamingService(namingService);
            logger.info("NacosGrpcDiscoveryConfig initialized: server={}, namespace={}, fallback={}:{}",
                    serverAddr, namespace, fallbackHost, fallbackPort);
        } catch (NacosException e) {
            logger.error("Failed to create Nacos NamingService for {}: {} (fallback will be used)",
                    serverAddr, e.getMessage(), e);
        }
    }

    @PreDestroy
    public void shutdown() {
        if (namingService != null) {
            try {
                namingService.shutDown();
            } catch (NacosException e) {
                logger.warn("Failed to shutdown Nacos NamingService: {}", e.getMessage());
            }
        }
    }
}

package com.rag.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.discovery.EnableDiscoveryClient;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Spring Cloud Gateway 入口。
 * 启用服务发现（Spring Cloud Alibaba Nacos），routes 通过 lb://service-name 解析实例。
 * 启用 @Scheduling 以支持 {@link com.rag.gateway.config.GatewayRouteWarmup} 的巡检逻辑。
 */
@SpringBootApplication
@EnableDiscoveryClient
@EnableScheduling
public class GatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }
}
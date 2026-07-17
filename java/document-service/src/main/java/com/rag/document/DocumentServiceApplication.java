package com.rag.document;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.client.discovery.EnableDiscoveryClient;

/**
 * document-service 入口。
 * 启用服务发现（Nacos）：被 Gateway 通过 lb://document-service 路由。
 */
@SpringBootApplication
@EnableDiscoveryClient
public class DocumentServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(DocumentServiceApplication.class, args);
    }
}
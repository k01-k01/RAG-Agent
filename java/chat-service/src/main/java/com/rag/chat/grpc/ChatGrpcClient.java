package com.rag.chat.grpc;

import com.rag.chat.dto.ChatRequest;
import com.rag.proto.chat.v1.ChatEvent;
import com.rag.proto.chat.v1.ChatServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

/**
 * gRPC client：调用 Python FastAPI 的 ChatService.ChatStream（:50051）。
 * <p>
 * 核心桥接：gRPC server-streaming 回调式 API → Reactor Flux&lt;String&gt;。
 * 每次 {@link ChatEvent} 一次性映射成一个完整 SSE 帧字符串，下游 WebFlux
 * 配合 {@code produces = TEXT_PLAIN} 直发前端，与现有 SSE 透传行为等价。
 * <p>
 * 不使用 grpc-java 自带的 Reactor stub，避免和 SSE "按 string 切片"语义不匹配；
 * 用 {@link StreamObserver} + {@link Sinks.Many} 简单直接。
 * <p>
 * 注意：本类的入参 {@link ChatRequest} 是 DTO（com.rag.chat.dto.ChatRequest），
 * 而 gRPC 入参是 proto 生成的 com.rag.proto.chat.v1.ChatRequest；
 * Java 没有 import ... as ... 语法，所以 proto 版本用全限定名。
 */
@Component
@ConditionalOnProperty(name = "chat.client.protocol", havingValue = "grpc")
public class ChatGrpcClient {

    private static final Logger logger = LoggerFactory.getLogger(ChatGrpcClient.class);

    @Value("${chat.client.grpc.target:nacos://python-grpc-server}")
    private String grpcTarget;

    @Value("${chat.client.grpc.deadline-seconds:600}")
    private long deadlineSeconds;

    private ManagedChannel channel;
    private ChatServiceGrpc.ChatServiceStub stub;

    @PostConstruct
    public void init() {
        // grpcTarget 形如 nacos://python-grpc-server
        // 由 NacosGrpcNameResolverProvider 解析（SPI 注册在 META-INF/services/io.grpc.NameResolverProvider）
        // gRPC 内置 round_robin 负载均衡在多实例间轮询
        logger.info("Initializing gRPC client with Nacos name resolver: {}", grpcTarget);
        channel = ManagedChannelBuilder.forTarget(grpcTarget)
                .defaultLoadBalancingPolicy("round_robin")
                .usePlaintext()
                .keepAliveTime(60, java.util.concurrent.TimeUnit.SECONDS)
                .keepAliveTimeout(20, java.util.concurrent.TimeUnit.SECONDS)
                .keepAliveWithoutCalls(true)
                .build();
        stub = ChatServiceGrpc.newStub(channel);
    }

    @PreDestroy
    public void shutdown() {
        if (channel != null && !channel.isShutdown()) {
            logger.info("Shutting down gRPC client channel");
            channel.shutdownNow();
        }
    }

    /**
     * 调用 Python ChatService.ChatStream，返回 Flux&lt;String&gt;（SSE 帧）。
     */
    public Flux<String> chatStream(ChatRequest request) {
        com.rag.proto.chat.v1.ChatRequest protoReq = com.rag.proto.chat.v1.ChatRequest.newBuilder()
                .setMessage(nullToEmpty(request.getMessage()))
                .setKnowledgeBaseId(nullToEmpty(request.getKnowledgeBaseId()))
                .setConversationId(nullToEmpty(request.getConversationId()))
                .setAgentType("")
                .build();

        Sinks.Many<String> sink = Sinks.many().unicast().onBackpressureBuffer();

        stub
            .withDeadlineAfter(deadlineSeconds, java.util.concurrent.TimeUnit.SECONDS)
            .chatStream(protoReq, new StreamObserver<ChatEvent>() {
                @Override
                public void onNext(ChatEvent ev) {
                    String sse = ChatEventToSseMapper.toSse(ev);
                    if (sse == null) {
                        return;
                    }
                    Sinks.EmitResult r = sink.tryEmitNext(sse);
                    if (r.isFailure()) {
                        logger.warn("Failed to emit ChatEvent SSE: {}", r);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    logger.error("gRPC ChatStream error: {}", t.getMessage(), t);
                    String errSse = ChatEventToSseMapper.errorSse(t);
                    sink.tryEmitNext(errSse);
                    sink.tryEmitComplete();
                }

                @Override
                public void onCompleted() {
                    logger.debug("gRPC ChatStream completed");
                    sink.tryEmitComplete();
                }
            });

        return sink.asFlux();
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }
}

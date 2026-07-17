package com.rag.chat.grpc;

import com.rag.proto.conversation.v1.ConversationServiceGrpc;
import com.rag.proto.conversation.v1.SaveMessageRequest;
import com.rag.proto.conversation.v1.SaveMessageResponse;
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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * gRPC client：调用 Python FastAPI 的 ConversationService.SaveMessage（:50051）。
 * <p>
 * 替换原 HTTP POST /api/conversations/save_message（Java → Python），
 * 用于 L1 缓存命中时异步保存对话消息。
 */
@Component
@ConditionalOnProperty(name = "chat.client.protocol", havingValue = "grpc")
public class ConversationGrpcClient {

    private static final Logger logger = LoggerFactory.getLogger(ConversationGrpcClient.class);

    @Value("${chat.client.grpc.target:nacos://python-grpc-server}")
    private String grpcTarget;

    private ManagedChannel channel;
    private ConversationServiceGrpc.ConversationServiceStub stub;

    @PostConstruct
    public void init() {
        // 走 Nacos NameResolver（与 ChatGrpcClient 共享同一 serviceName "python-grpc-server"）
        // 由 NacosGrpcNameResolverProvider 解析，gRPC round_robin 轮询多实例
        channel = ManagedChannelBuilder.forTarget(grpcTarget)
                .defaultLoadBalancingPolicy("round_robin")
                .usePlaintext()
                .keepAliveTime(60, TimeUnit.SECONDS)
                .keepAliveTimeout(20, TimeUnit.SECONDS)
                .build();
        stub = ConversationServiceGrpc.newStub(channel);
        logger.info("Initialized gRPC client to Python ConversationService via Nacos: {}", grpcTarget);
    }

    @PreDestroy
    public void shutdown() {
        if (channel != null && !channel.isShutdown()) {
            channel.shutdownNow();
        }
    }

    /**
     * 异步保存对话消息（fire-and-forget，不阻塞调用线程）。
     * <p>
     * 与原 WebClient.subscribe(...) 行为对齐 —— 失败仅 log，不抛异常。
     */
    public void saveMessageAsync(
            String conversationId,
            String message,
            String answer,
            String agentType,
            String sources
    ) {
        SaveMessageRequest req = SaveMessageRequest.newBuilder()
                .setConversationId(conversationId == null ? "" : conversationId)
                .setMessage(message == null ? "" : message)
                .setAnswer(answer == null ? "" : answer)
                .setAgentType(agentType == null ? "chat" : agentType)
                .setSources(sources == null ? "" : sources)
                .build();

        final CountDownLatch latch = new CountDownLatch(1);
        stub
            .withDeadlineAfter(10, TimeUnit.SECONDS)
            .saveMessage(req, new StreamObserver<SaveMessageResponse>() {
                @Override
                public void onNext(SaveMessageResponse resp) {
                    if (resp.getSuccess()) {
                        logger.info("gRPC SaveMessage OK: conv_id={}", resp.getConversationId());
                    } else {
                        logger.warn("gRPC SaveMessage returned success=false");
                    }
                }

                @Override
                public void onError(Throwable t) {
                    logger.error("gRPC SaveMessage error: {}", t.getMessage());
                    latch.countDown();
                }

                @Override
                public void onCompleted() {
                    latch.countDown();
                }
            });

        // 不阻塞调用方 —— 后台跑即可
        // latch 留着是为了便于将来测试，当前只 fire-and-forget
    }
}

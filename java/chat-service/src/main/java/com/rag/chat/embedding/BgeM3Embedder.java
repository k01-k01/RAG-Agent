package com.rag.chat.embedding;

import com.rag.proto.embedding.v1.EmbedRequest;
import com.rag.proto.embedding.v1.EmbedResponse;
import com.rag.proto.embedding.v1.EmbeddingServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Locale;

/**
 * BGE-M3 dense embedding 调用器（gRPC 客户端版本）。
 *
 * <p>历史上这里用 onnxruntime + onnxruntime-extensions 在 JVM 内做本地推理。
 * 0.13.0 在 Apple Silicon (osx-aarch64) 下缺少 libonnxruntime_extensions4j_jni.dylib，
 * 0.15.0 又不在 aliyun 镜像里，整个本地 ONNX 路径成为不可维护。
 *
 * <p>重构后这里只剩一个职责：通过 Nacos 解析到的 python-grpc-server :50051，
 * 调用 EmbeddingService.Embed 拿回 1024 维 float 向量。模型只下在 Python 端一份，
 * Java 进程不再加载 ONNX 模型，启动延迟和 JVM 内存占用都显著下降。
 *
 * <p>对外 API 完全不变（{@link #embed(String)} / {@link #isReady()} /
 * {@link #toPgVectorString(float[])}），所以 {@code L2SemanticCache} 不用改一行。
 *
 * <p>故障策略：gRPC 调用抛异常时，本类返回 null 并把 ready 置为 false；
 * 调用方 L2SemanticCache 已有 isReady() 保护，自然降级到"跳过 L2 写"—— L1 (Redis) 不受影响。
 */
@Component
public class BgeM3Embedder {

    private static final Logger logger = LoggerFactory.getLogger(BgeM3Embedder.class);

    /** dense embedding 维度（BGE-M3 固定 1024） */
    public static final int DIM = 1024;

    @Value("${rag.embedding.grpc.target:nacos://python-grpc-server}")
    private String grpcTarget;

    @Value("${rag.embedding.grpc.deadline-seconds:10}")
    private long deadlineSeconds;

    private ManagedChannel channel;
    private EmbeddingServiceGrpc.EmbeddingServiceBlockingStub stub;
    private volatile boolean ready = false;

    @PostConstruct
    public void init() {
        // 跟 ChatGrpcClient 同样的 Nacos 解析 + round_robin + keepalive
        logger.info("Initializing BGE-M3 embedder gRPC client, target={}", grpcTarget);
        channel = ManagedChannelBuilder.forTarget(grpcTarget)
                .defaultLoadBalancingPolicy("round_robin")
                .usePlaintext()
                .keepAliveTime(60, java.util.concurrent.TimeUnit.SECONDS)
                .keepAliveTimeout(20, java.util.concurrent.TimeUnit.SECONDS)
                .keepAliveWithoutCalls(true)
                .build();
        stub = EmbeddingServiceGrpc.newBlockingStub(channel);

        try {
            warmup();
            ready = true;
            logger.info("BgeM3Embedder gRPC client ready (target={}, dim={})", grpcTarget, DIM);
        } catch (Exception e) {
            // 暖启动失败不致命：Python 可能还没起，把 ready=false 让后续 L2 写降级
            logger.warn("BgeM3Embedder warmup failed (non-fatal): {}", e.getMessage());
            ready = false;
        }
    }

    private void warmup() {
        long start = System.currentTimeMillis();
        float[] v = embedInternal("warmup");
        long elapsed = System.currentTimeMillis() - start;
        logger.info("BGE-M3 warmup done in {} ms, dense_norm={}", elapsed, norm(v));
    }

    /**
     * 把单条文本编码为 1024 维 dense embedding 浮点向量。
     *
     * <p>由 Python 端 sentence-transformers BGE-M3 算出来，输出**已 L2 normalize**，
     * 可直接用于 pgvector cosine 相似度计算。
     *
     * @param text 用户问题（任意非空字符串）
     * @return 1024 维 float 数组；故障时返回 null（调用方应先 {@link #isReady()} 判空）
     */
    public synchronized float[] embed(String text) {
        if (!ready || stub == null) {
            logger.warn("BgeM3Embedder not ready, skipping embed");
            return null;
        }
        if (text == null || text.isEmpty()) {
            // 与 Python 端 embedder.py:49-51 行为一致：空文本返回全 0 向量
            float[] zero = new float[DIM];
            return zero;
        }
        return embedInternal(text);
    }

    private float[] embedInternal(String text) {
        try {
            EmbedRequest req = EmbedRequest.newBuilder().addTexts(text).build();
            EmbedResponse resp = stub
                    .withDeadlineAfter(deadlineSeconds, java.util.concurrent.TimeUnit.SECONDS)
                    .embed(req);

            // proto 约定 dim 固定 1024；返回值拼接为 flat list，按 dim 切单个向量
            if (resp.getDim() != DIM) {
                throw new IllegalStateException(
                        "Unexpected embedding dim from Python: " + resp.getDim() + " (expected " + DIM + ")");
            }
            int n = resp.getValuesCount();
            if (n < DIM) {
                throw new IllegalStateException(
                        "Embedding values too short: " + n + " (expected " + DIM + ")");
            }
            float[] v = new float[DIM];
            for (int i = 0; i < DIM; i++) {
                v[i] = resp.getValues(i);
            }
            return v;
        } catch (StatusRuntimeException e) {
            logger.error("gRPC embed call failed: {} (status={})", e.getMessage(), e.getStatus());
            // 第一次失败就标未就绪，避免每次 L2 写都打 ERROR
            ready = false;
            return null;
        }
    }

    /**
     * 把 1024 维 float 向量格式化为 pgvector 可接受的字符串 "[0.1,0.2,...]"。
     * <p>
     * pgvector 的 vector 类型可接收标准化字符串或数组，强转 ::vector 时用字符串最稳。
     * 浮点数保留 6 位小数（与 sentence-transformers 默认精度一致）。
     */
    public static String toPgVectorString(float[] vector) {
        StringBuilder sb = new StringBuilder(vector.length * 10);
        sb.append('[');
        for (int i = 0; i < vector.length; i++) {
            if (i > 0) sb.append(',');
            sb.append(String.format(Locale.ROOT, "%.6f", vector[i]));
        }
        sb.append(']');
        return sb.toString();
    }

    private static double norm(float[] v) {
        double s = 0;
        for (float x : v) s += x * x;
        return Math.sqrt(s);
    }

    public boolean isReady() {
        return ready;
    }

    @PreDestroy
    public void close() {
        if (channel != null && !channel.isShutdown()) {
            logger.info("Shutting down BgeM3Embedder gRPC channel");
            channel.shutdownNow();
        }
        ready = false;
        logger.info("BgeM3Embedder closed");
    }
}

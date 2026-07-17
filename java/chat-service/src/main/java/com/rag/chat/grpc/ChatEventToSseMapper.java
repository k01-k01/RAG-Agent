package com.rag.chat.grpc;

import com.rag.proto.chat.v1.ChatEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ChatEvent（protobuf）→ SSE wire format 字符串 映射器。
 * <p>
 * 关键不变量：SSE wire format 与改造前 100% 相同，前端 fetch/EventSource 解析代码一行不改。
 * <p>
 * 映射规则（与 main.py:181-346 现有 yield 一一对应）：
 * <ul>
 *   <li>text/thinking/tool_call/observation/evaluation/agent/conversation_id → "event: message"</li>
 *   <li>sources → "event: message"（content 是 JSON 字符串，与原 json.dumps 嵌套行为一致）</li>
 *   <li>done → "event: done"</li>
 *   <li>error → "event: error"</li>
 * </ul>
 */
public class ChatEventToSseMapper {

    private static final Logger logger = LoggerFactory.getLogger(ChatEventToSseMapper.class);

    private ChatEventToSseMapper() {}

    /**
     * 把单个 ChatEvent 转成完整 SSE 帧字符串（以 \n\n 结束）。
     * 返回的字符串是直接 yield 给 WebFlux 的一帧，前端能立即解析。
     */
    public static String toSse(ChatEvent ev) {
        String eventType = ev.getEventType();

        switch (eventType) {
            case "done":
                return "event: done\ndata: {\"type\":\"done\"}\n\n";

            case "error":
                return String.format(
                        "event: error\ndata: {\"type\":\"error\",\"content\":%s}\n\n",
                        jsonString(ev.getContent()));

            case "conversation_id":
                return String.format(
                        "event: message\ndata: {\"type\":\"conversation_id\",\"content\":%s}\n\n",
                        jsonString(ev.getContent()));

            case "text":
            case "thinking":
            case "observation":
            case "evaluation":
            case "agent":
                return String.format(
                        "event: message\ndata: {\"type\":%s,\"content\":%s}\n\n",
                        jsonString(eventType),
                        jsonString(ev.getContent()));

            case "tool_call":
                String toolName = ev.getContent();
                String argsJson = ev.getExtraJson();
                if (argsJson == null && ev.hasToolCall()) {
                    argsJson = ev.getToolCall().getArgsJson();
                }
                if (argsJson == null) argsJson = "{}";
                return String.format(
                        "event: message\ndata: {\"type\":\"tool_call\",\"content\":%s,\"args\":%s}\n\n",
                        jsonString(toolName),
                        argsJson);

            case "sources":
                // content 是 JSON 字符串（嵌套），前端 JSON.parse 两次
                // 必须用 jsonString() 包装，确保输出是 "content":"[{\"title\":...}]" 的格式，
                // 而不是 "content":[{"title":...}]。否则前端 JSON.parse(event.content) 会因类型错误失败。
                String sourcesStr = ev.getContent();
                if (sourcesStr == null && ev.hasSources()) {
                    sourcesStr = ev.getSources().getSourcesJson();
                }
                if (sourcesStr == null) sourcesStr = "[]";
                return String.format(
                        "event: message\ndata: {\"type\":\"sources\",\"content\":%s}\n\n",
                        jsonString(sourcesStr));

            case "tool_result":
                logger.debug("Dropping tool_result event (not for frontend)");
                return null;

            default:
                logger.warn("Unknown ChatEvent.event_type={}, treating as text", eventType);
                return String.format(
                        "event: message\ndata: {\"type\":\"text\",\"content\":%s}\n\n",
                        jsonString(ev.getContent()));
        }
    }

    /**
     * 把 Java String 包装成合法 JSON 字符串值（含两侧双引号 + 内部转义）。
     */
    private static String jsonString(String s) {
        if (s == null) return "\"\"";
        try {
            return ObjectMapperHolder.MAPPER.writeValueAsString(s);
        } catch (Exception e) {
            logger.error("Failed to JSON-encode string: {}", e.getMessage());
            return "\"\"";
        }
    }

    /**
     * 业务级错误：包装成 SSE error 帧。
     */
    public static String errorSse(Throwable t) {
        String msg = t.getMessage() == null ? t.getClass().getSimpleName() : t.getMessage();
        return String.format(
                "event: error\ndata: {\"type\":\"error\",\"content\":%s}\n\n",
                jsonString("服务暂时不可用，请稍后再试。(" + msg + ")"));
    }

    static final class ObjectMapperHolder {
        static final com.fasterxml.jackson.databind.ObjectMapper MAPPER =
                new com.fasterxml.jackson.databind.ObjectMapper();
    }
}
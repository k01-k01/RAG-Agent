package com.rag.chat.grpc;

import com.rag.proto.chat.v1.ChatEvent;
import com.rag.proto.chat.v1.SourcesPayload;
import com.rag.proto.chat.v1.ToolCall;
import com.rag.proto.common.v1.Source;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ChatEventToSseMapper 单元测试 —— 覆盖 10+ 种事件类型 → SSE wire format 的映射。
 * <p>
 * 关键不变量：mapper 输出与原 HTTP/SSE 透传 100% 一致，前端解析代码零修改。
 */
class ChatEventToSseMapperTest {

    @Test
    void text_event_produces_event_message_with_text_type() {
        ChatEvent ev = ChatEvent.newBuilder()
                .setEventType("text")
                .setContent("你好")
                .build();
        String sse = ChatEventToSseMapper.toSse(ev);
        assertEquals("event: message\ndata: {\"type\":\"text\",\"content\":\"你好\"}\n\n", sse);
    }

    @Test
    void thinking_event_keeps_thinking_type() {
        ChatEvent ev = ChatEvent.newBuilder()
                .setEventType("thinking")
                .setContent("让我想想...")
                .build();
        String sse = ChatEventToSseMapper.toSse(ev);
        assertTrue(sse.startsWith("event: message\ndata: "));
        assertTrue(sse.contains("\"type\":\"thinking\""));
        assertTrue(sse.contains("\"content\":\"让我想想...\""));
        assertTrue(sse.endsWith("\n\n"));
    }

    @Test
    void tool_call_event_includes_args_json_inline() {
        ToolCall tc = ToolCall.newBuilder()
                .setTool("retrieve_knowledge")
                .setArgsJson("{\"query\":\"什么是RAG\"}")
                .build();
        ChatEvent ev = ChatEvent.newBuilder()
                .setEventType("tool_call")
                .setContent("retrieve_knowledge")
                .setToolCall(tc)
                .setExtraJson("{\"query\":\"什么是RAG\"}")
                .build();
        String sse = ChatEventToSseMapper.toSse(ev);
        assertTrue(sse.contains("\"type\":\"tool_call\""));
        assertTrue(sse.contains("\"content\":\"retrieve_knowledge\""));
        // args 字段是 JSON 对象字面量，不是字符串
        assertTrue(sse.contains("\"args\":{\"query\":\"什么是RAG\"}"));
    }

    @Test
    void sources_event_embeds_json_string_as_content() {
        // 模拟 main.py:290-296 yield 的 sources 事件：
        // {"type":"sources","content":"<json.dumps(sources_data)>"}
        // content 是 JSON 字符串（嵌套），前端 JSON.parse 两次
        SourcesPayload sp = SourcesPayload.newBuilder()
                .setSourcesJson("[{\"id\":\"1\",\"source\":\"doc.pdf\"}]")
                .build();
        ChatEvent ev = ChatEvent.newBuilder()
                .setEventType("sources")
                .setContent("[{\"id\":\"1\",\"source\":\"doc.pdf\"}]")
                .setSources(sp)
                .build();
        String sse = ChatEventToSseMapper.toSse(ev);
        assertTrue(sse.contains("\"type\":\"sources\""));
        // content 是 JSON 字符串，**不带外侧引号转义**（与原行为一致）
        assertTrue(sse.contains("\"content\":[{\"id\":\"1\",\"source\":\"doc.pdf\"}]"));
    }

    @Test
    void observation_and_evaluation_keep_their_types() {
        ChatEvent obs = ChatEvent.newBuilder()
                .setEventType("observation")
                .setContent("看到结果了")
                .build();
        String obsSse = ChatEventToSseMapper.toSse(obs);
        assertTrue(obsSse.contains("\"type\":\"observation\""));

        ChatEvent eva = ChatEvent.newBuilder()
                .setEventType("evaluation")
                .setContent("评估：相关")
                .build();
        String evaSse = ChatEventToSseMapper.toSse(eva);
        assertTrue(evaSse.contains("\"type\":\"evaluation\""));
    }

    @Test
    void agent_event_keeps_agent_type() {
        ChatEvent ev = ChatEvent.newBuilder()
                .setEventType("agent")
                .setContent("🔧 retrieve_knowledge")
                .build();
        String sse = ChatEventToSseMapper.toSse(ev);
        assertTrue(sse.contains("\"type\":\"agent\""));
        assertTrue(sse.contains("🔧 retrieve_knowledge"));
    }

    @Test
    void conversation_id_event_emits_content_with_id() {
        ChatEvent ev = ChatEvent.newBuilder()
                .setEventType("conversation_id")
                .setContent("uuid-1234")
                .build();
        String sse = ChatEventToSseMapper.toSse(ev);
        assertTrue(sse.contains("\"type\":\"conversation_id\""));
        assertTrue(sse.contains("\"content\":\"uuid-1234\""));
    }

    @Test
    void done_event_emits_event_done_with_type_done() {
        ChatEvent ev = ChatEvent.newBuilder()
                .setEventType("done")
                .build();
        String sse = ChatEventToSseMapper.toSse(ev);
        assertEquals("event: done\ndata: {\"type\":\"done\"}\n\n", sse);
    }

    @Test
    void error_event_emits_event_error_with_content() {
        ChatEvent ev = ChatEvent.newBuilder()
                .setEventType("error")
                .setContent("LLM 调用失败")
                .build();
        String sse = ChatEventToSseMapper.toSse(ev);
        assertTrue(sse.startsWith("event: error\ndata: "));
        assertTrue(sse.contains("\"type\":\"error\""));
        assertTrue(sse.contains("\"content\":\"LLM 调用失败\""));
    }

    @Test
    void tool_result_event_returns_null_and_is_dropped() {
        ChatEvent ev = ChatEvent.newBuilder()
                .setEventType("tool_result")
                .setContent("内部结果")
                .build();
        // 内部事件，不直发前端
        assertNull(ChatEventToSseMapper.toSse(ev));
    }

    @Test
    void unknown_event_type_falls_back_to_text() {
        ChatEvent ev = ChatEvent.newBuilder()
                .setEventType("future_event")
                .setContent("xx")
                .build();
        String sse = ChatEventToSseMapper.toSse(ev);
        assertNotNull(sse);
        assertTrue(sse.contains("\"type\":\"text\""));
        assertTrue(sse.contains("\"content\":\"xx\""));
    }

    @Test
    void special_characters_in_content_are_json_escaped() {
        ChatEvent ev = ChatEvent.newBuilder()
                .setEventType("text")
                .setContent("line1\nline2 \"quoted\"")
                .build();
        String sse = ChatEventToSseMapper.toSse(ev);
        // 验证 JSON 字符串字段被正确转义
        assertTrue(sse.contains("line1\\nline2 \\\"quoted\\\""));
    }

    @Test
    void error_sse_helper_produces_event_error_with_chinese_message() {
        String sse = ChatEventToSseMapper.errorSse(new RuntimeException("timeout"));
        assertNotNull(sse);
        assertTrue(sse.startsWith("event: error\ndata: "));
        assertTrue(sse.contains("\"type\":\"error\""));
        assertTrue(sse.contains("服务暂时不可用"));
        assertTrue(sse.contains("timeout"));
    }
}

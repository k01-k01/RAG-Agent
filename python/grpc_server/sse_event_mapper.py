"""
SSE 事件 dict ↔ ChatEvent oneof 互转。

复用 main.py._stream_chat_response 现有的 yield 格式：
  {"event": "message"|"conversation_id"|"done"|"error", "data": "<json 字符串>"}

data 是 {"type": "text"|"thinking"|"tool_call"|"observation"|"evaluation"|"sources"|
              "agent"|"conversation_id"|"done"|"error", "content": ..., "args": ...}

本模块只做"通信层"适配，业务逻辑零修改。
"""
import json
import logging
from typing import Optional

from generated.chat.v1 import chat_pb2

logger = logging.getLogger(__name__)


def sse_to_chat_event(sse_event: dict) -> Optional[chat_pb2.ChatEvent]:
    """
    把 _stream_chat_response 产出的单个事件 dict 转换为 ChatEvent。

    返回 None 表示该事件应被丢弃（例如 tool_result 不直接发前端）。
    """
    event_name = sse_event.get("event", "")
    data_raw = sse_event.get("data", "")

    # 解析 data JSON
    try:
        data = json.loads(data_raw) if isinstance(data_raw, str) else data_raw
    except (json.JSONDecodeError, TypeError) as e:
        logger.warning("Failed to parse SSE data JSON: %s, raw=%r", e, data_raw[:200])
        return None

    data_type = data.get("type", "")
    content = data.get("content", "")
    extra_json_str = ""

    ev = chat_pb2.ChatEvent()

    if event_name == "done":
        ev.event_type = "done"
        # 兼容：data 可能不含 content，留空即可
        return ev

    if event_name == "error":
        ev.event_type = "error"
        ev.content = str(content)
        return ev

    if event_name == "conversation_id":
        ev.event_type = "conversation_id"
        ev.content = str(content)
        return ev

    if event_name == "message":
        # data_type 决定具体消息类型
        if data_type == "text":
            ev.event_type = "text"
            ev.content = str(content)
        elif data_type == "thinking":
            ev.event_type = "thinking"
            ev.content = str(content)
        elif data_type == "tool_call":
            # tool_call: content=tool_name, args=args dict
            ev.event_type = "tool_call"
            ev.content = str(content)
            args = data.get("args", {})
            if args:
                ev.extra_json = json.dumps(args, ensure_ascii=False)
            tc = chat_pb2.ToolCall()
            tc.tool = str(content)
            tc.args_json = ev.extra_json
            ev.tool_call.CopyFrom(tc)
        elif data_type == "agent":
            ev.event_type = "agent"
            ev.content = str(content)
        elif data_type == "observation":
            ev.event_type = "observation"
            ev.content = str(content)
        elif data_type == "evaluation":
            ev.event_type = "evaluation"
            ev.content = str(content)
        elif data_type == "sources":
            ev.event_type = "sources"
            # content 是 JSON 字符串（嵌套！）
            content_str = str(content) if content else "[]"
            ev.content = content_str
            sp = chat_pb2.SourcesPayload()
            sp.sources_json = content_str
            ev.sources.CopyFrom(sp)
        else:
            # 未知 type：降级为 text，不丢消息
            logger.warning("Unknown SSE message data_type=%r, treating as text", data_type)
            ev.event_type = "text"
            ev.content = str(content)
        return ev

    # 未知 event_name：降级为 error 事件，避免丢消息
    logger.warning("Unknown SSE event name=%r, data_type=%r", event_name, data_type)
    ev.event_type = "error"
    ev.content = f"Unknown SSE event: {event_name}/{data_type}"
    return ev

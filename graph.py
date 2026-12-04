"""
graph.py — Nối các node thành graph, gắn checkpoint, và chạy / dừng / chạy tiếp.
(Router route_after_validate nằm trong nodes.py, cạnh validator.)

    START → planner → executor → validator ─┬→ executor  (lô tiếp / làm lại)
               ▲                            ├→ planner   (lập lại kế hoạch)
               └────────────────────────────┤
                                            ├→ reporter → END
                                            └→ human    → END
"""

import sqlite3
import threading
from typing import Iterator

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.graph import END, START, StateGraph

from config import (DB_PATH, RECURSION_LIMIT, AgentState, RunOptions,
                    initial_state, load_transactions)
from nodes import executor, human, planner, reporter, route_after_validate, validator


# =====================================================================
# 1. NỐI GRAPH + CHECKPOINTER SQLITE
# ---------------------------------------------------------------------
# SqliteSaver ghi toàn bộ state xuống checkpoints.db sau MỖI node.
# =====================================================================

def build_app():
    g = StateGraph(AgentState)
    g.add_node("planner", planner)
    g.add_node("executor", executor)
    g.add_node("validator", validator)
    g.add_node("reporter", reporter)
    g.add_node("human", human)

    g.add_edge(START, "planner")
    g.add_edge("planner", "executor")
    g.add_edge("executor", "validator")
    g.add_conditional_edges("validator", route_after_validate,
                            ["executor", "planner", "reporter", "human"])
    g.add_edge("reporter", END)
    g.add_edge("human", END)

    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    return g.compile(checkpointer=SqliteSaver(conn))


_app = None
_lock = threading.Lock()
_stop_flags: dict[str, threading.Event] = {}   # thread_id → cờ "xin dừng"


def get_app():
    """Tạo app một lần, dùng chung cho mọi lần chạy."""
    global _app
    with _lock:
        if _app is None:
            _app = build_app()
    return _app


# =====================================================================
# 2. CHẠY MỚI / CHẠY TIẾP / DỪNG
# ---------------------------------------------------------------------
# Mỗi phiên có một thread_id riêng ("mã hồ sơ"). Checkpoint lưu theo nó.
# =====================================================================

def get_status(thread_id: str) -> dict:
    """Đọc checkpoint mới nhất của một thread."""
    snap = get_app().get_state({"configurable": {"thread_id": thread_id}})
    if not snap.values:
        return {"exists": False}
    v = snap.values
    return {
        "exists": True,
        "finished": not snap.tasks,   # Không còn task nào chờ → đã chạy tới END
        "next_node": snap.tasks[0].name if snap.tasks else None,
        # Node bị ngắt nhưng đã chạy xong và kết quả đã lưu → không chạy lại
        "next_has_result": bool(snap.tasks and snap.tasks[0].result is not None),
        "transactions": v["transactions"], "plan": v["plan"], "current": v["current"],
        "approved": v["approved"], "draft": v["draft"], "replan_count": v["replan_count"],
    }


def request_stop(thread_id: str) -> bool:
    """Xin dừng: agent dừng sau bước đang chạy (bước đó đã được checkpoint)."""
    flag = _stop_flags.get(thread_id)
    if flag:
        flag.set()
    return flag is not None


def run(thread_id: str, options: RunOptions, resume: bool = False,
        batch_size: int = 10) -> Iterator[dict]:
    """Chạy agent, trả về lần lượt từng sự kiện. resume=True: chạy tiếp từ checkpoint."""
    app = get_app()
    config = {"configurable": {"thread_id": thread_id, **vars(options)},
              "recursion_limit": RECURSION_LIMIT}
    status = get_status(thread_id)

    # 1. Chuẩn bị đầu vào
    if resume:
        if not status["exists"] or status["finished"]:
            yield {"type": "error", "message": f"Thread '{thread_id}' không có gì để chạy tiếp."}
            return
        yield {"type": "resume", "thread": thread_id, **status}
        graph_input = None   # None = không có input mới, chạy tiếp từ checkpoint
    else:
        if status["exists"]:
            yield {"type": "error", "message": f"Thread '{thread_id}' đã tồn tại."}
            return
        transactions = load_transactions()
        yield {"type": "start", "thread": thread_id, "transactions": transactions}
        graph_input = initial_state(transactions, batch_size)

    # 2. Chạy graph, chuyển tiếp từng sự kiện mà node phát ra (stream_mode="custom")
    stop_flag = _stop_flags[thread_id] = threading.Event()
    try:
        for event in app.stream(graph_input, config, stream_mode="custom"):
            yield event
            if stop_flag.is_set():   # Thoát vòng lặp → graph dừng, checkpoint vẫn còn
                yield {"type": "paused", "thread": thread_id, **_progress(thread_id)}
                return
        yield {"type": "done", "thread": thread_id, **_progress(thread_id)}
    except Exception as e:  # noqa: BLE001 — báo lỗi ra giao diện thay vì sập server
        yield {"type": "error", "message": f"{type(e).__name__}: {e}"}
    finally:
        _stop_flags.pop(thread_id, None)


def _progress(thread_id: str) -> dict:
    s = get_status(thread_id)
    return {"approved_count": len(s.get("approved", {})), "total": len(s.get("transactions", []))}

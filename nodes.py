"""
nodes.py — Các bước (node) của agent.

    Phần A. Công cụ chung: phát sự kiện, gọi LLM, LLM giả lập
    Phần B. PLAN      planner()    Chia việc lớn thành các lô nhỏ
    Phần C. EXECUTE   executor()   Làm đúng MỘT lô, với context gọn
    Phần D. VALIDATE  validator()  Kiểm tra cứng bằng code + route_after_validate() (router)
    Phần E. KẾT THÚC  reporter()   Báo cáo + đối soát;  human()  gọi con người
"""

import csv
import os
import time

from langchain_core.runnables import RunnableConfig
from langgraph.config import get_stream_writer
from pydantic import BaseModel, Field

from config import (CATEGORIES, DEFAULT_MODEL, INCOME_CATEGORIES, MAX_REPLANS,
                    MAX_RETRIES, OUTPUT_PATH, AgentState, get_options)


# #####################################################################
# PHẦN A. CÔNG CỤ CHUNG
# #####################################################################

def emit(event_type: str, **data) -> None:
    """Phát sự kiện ra ngoài (giao diện web / dòng lệnh) ngay khi node đang chạy.
    Người gọi nhận được nhờ app.stream(..., stream_mode="custom")."""
    get_stream_writer()({"type": event_type, "t": round(time.time(), 3), **data})


# ---------- Khuôn JSON bắt LLM trả về (structured output) ----------

class Step(BaseModel):
    start: int = Field(description="Vị trí dòng bắt đầu (tính cả)")
    end: int = Field(description="Vị trí dòng kết thúc (KHÔNG tính)")
    description: str = Field(description="Mô tả ngắn việc cần làm")


class Plan(BaseModel):
    steps: list[Step]


class Label(BaseModel):
    id: int
    category: str = Field(description="Một nhãn trong danh mục cho phép")


class LabelResult(BaseModel):
    labels: list[Label]


# ---------- Gọi LLM thật ----------

def _llm():
    """Đổi model bằng biến môi trường MODEL, ví dụ anthropic:claude-sonnet-4-5."""
    from langchain.chat_models import init_chat_model
    return init_chat_model(os.getenv("MODEL", DEFAULT_MODEL), temperature=0)


def llm_plan(goal: str, start: int, end: int, batch_size: int, feedback: str = "") -> list[dict]:
    prompt = (f"Mục tiêu: {goal}\n"
              f"Cần xử lý các giao dịch từ vị trí {start} đến {end - 1}.\n"
              f"Chia thành các bước liên tiếp, mỗi bước tối đa {batch_size} dòng. "
              f"'start' tính cả, 'end' không tính.\n")
    if feedback:
        prompt += f"Lần trước thất bại vì:\n{feedback}\nHãy chia nhỏ hơn.\n"
    result = _llm().with_structured_output(Plan).invoke(prompt)
    return [s.model_dump() for s in result.steps]


def llm_classify(batch: list[dict], feedback: str = "") -> dict:
    rows = "\n".join(f"- id={t['id']} | {t['description']} | {t['amount']:,} VND" for t in batch)
    prompt = ("Bạn là chuyên viên phân tích sao kê ngân hàng.\n"
              f"Gán đúng MỘT nhãn cho MỖI giao dịch, chỉ dùng: {', '.join(CATEGORIES)}.\n"
              "Luật: tiền vào (số dương) chỉ là 'Thu nhập' hoặc 'Chuyển khoản'; "
              "tiền ra (số âm) KHÔNG được là 'Thu nhập'.\n"
              f"Các giao dịch:\n{rows}\n")
    if feedback:
        prompt += f"\nLần trước bị từ chối vì các lỗi sau, hãy sửa:\n{feedback}\n"
    result = _llm().with_structured_output(LabelResult).invoke(prompt)
    return {str(x.id): x.category for x in result.labels}


# ---------- "LLM giả" bằng luật từ khoá (chạy khi không có API key) ----------

# Thứ tự quan trọng: GRABFOOD (Ăn uống) phải xét trước GRAB (Di chuyển).
KEYWORDS = {
    "Ăn uống": ["GRABFOOD", "SHOPEEFOOD", "COFFEE", "CAFE", "PHO ", "BUN", "BANH MI",
                "KFC", "LOTTERIA", "PIZZA"],
    "Di chuyển": ["GRAB", "BE GROUP", "XANH SM", "XANG", "PETROLIMEX", "VETC", "GUI XE"],
    "Mua sắm": ["SHOPEE", "LAZADA", "TIKI", "WINMART", "BACH HOA", "CIRCLE K",
                "UNIQLO", "THEGIOIDIDONG"],
    "Hoá đơn & tiện ích": ["EVN", "NUOC", "VIETTEL", "VNPT", "FPT TELECOM"],
    "Giải trí": ["CGV", "BHD", "NETFLIX", "SPOTIFY", "YOUTUBE"],
}


def split_evenly(start: int, end: int, size: int) -> list[dict]:
    return [{"start": i, "end": min(i + size, end),
             "description": f"Phân loại vị trí {i}–{min(i + size, end) - 1}"}
            for i in range(start, end, size)]


def mock_classify(batch: list[dict]) -> dict:
    labels = {}
    for t in batch:
        desc, amount = t["description"].upper(), t["amount"]
        if amount > 0:
            category = "Thu nhập" if any(k in desc for k in ["LUONG", "THUONG", "LAI "]) else "Chuyển khoản"
        elif desc.startswith("CK "):
            category = "Chuyển khoản"
        else:
            category = next((c for c, kws in KEYWORDS.items() if any(k in desc for k in kws)), "Khác")
        labels[str(t["id"])] = category
    return labels


# #####################################################################
# PHẦN B. PLAN — chia việc lớn thành các lô nhỏ
# ---------------------------------------------------------------------
# - Kế hoạch được GHI vào state["plan"], không nằm trong trí nhớ LLM.
# - Chỉ lập kế hoạch cho phần CHƯA xong.
# - Kế hoạch của LLM vẫn được kiểm tra lại bằng code.
# - Lập lại kế hoạch (sau nhiều lần thất bại) thì chia lô nhỏ đi một nửa.
# #####################################################################

def is_valid_plan(plan: list[dict], start: int, end: int, batch_size: int) -> bool:
    """Các lô phải nối liền, phủ kín [start, end) và không lô nào quá lớn."""
    pos = start
    for s in plan:
        if s["start"] != pos or s["end"] <= s["start"] or s["end"] - s["start"] > batch_size:
            return False
        pos = s["end"]
    return pos == end


def planner(state: AgentState, config: RunnableConfig) -> dict:
    options = get_options(config)
    txs, approved = state["transactions"], state["approved"]
    is_replan = bool(state["plan"])

    # 1. Vị trí giao dịch đầu tiên chưa được duyệt
    start = next((i for i, t in enumerate(txs) if str(t["id"]) not in approved), len(txs))
    end = len(txs)

    # 2. Lập lại kế hoạch → lô nhỏ hơn
    batch_size = max(1, state["batch_size"] // 2) if is_replan else state["batch_size"]

    # 3. Lập kế hoạch bằng LLM (hoặc chia đều khi giả lập), kiểm tra lại bằng code
    if options.mock:
        plan, source = split_evenly(start, end, batch_size), "chia đều (giả lập)"
    else:
        plan, source = llm_plan(state["goal"], start, end, batch_size,
                                state["feedback"] if is_replan else ""), "LLM"
        if not is_valid_plan(plan, start, end, batch_size):
            plan, source = split_evenly(start, end, batch_size), "LLM sai → chia đều"

    replan_count = state["replan_count"] + (1 if is_replan else 0)
    emit("plan", plan=plan, batch_size=batch_size, replan=is_replan,
         replan_count=replan_count, source=source, approved_count=len(approved))

    # 4. Ghi kế hoạch vào state (checkpointer sẽ lưu xuống SQLite)
    return {"plan": plan, "current": 0, "retries": 0,
            "batch_size": batch_size, "replan_count": replan_count}


# #####################################################################
# PHẦN C. EXECUTE — làm đúng MỘT lô, với context gọn
# ---------------------------------------------------------------------
# Executor chỉ thấy: danh mục, luật, các dòng của lô hiện tại và lỗi
# lần trước (nếu có). Kết quả là nhãn TẠM, chưa được tính là xong.
# #####################################################################

def executor(state: AgentState, config: RunnableConfig) -> dict:
    options = get_options(config)
    step = state["plan"][state["current"]]
    batch = state["transactions"][step["start"]:step["end"]]

    emit("execute_start", step=state["current"], total=len(state["plan"]),
         attempt=state["retries"] + 1, max_retries=MAX_RETRIES,
         ids=[t["id"] for t in batch], feedback=state["feedback"],
         source="giả lập" if options.mock else "LLM")

    # 1. Phân loại bằng LLM thật hoặc luật từ khoá
    draft = mock_classify(batch) if options.mock else llm_classify(batch, state["feedback"])

    # 2. (Chỉ để demo) Làm hỏng lần thử đầu của lô đầu: bỏ sót 1 dòng + dùng nhãn lạ
    simulated = (options.simulate_error and state["current"] == 0
                 and state["retries"] == 0 and state["replan_count"] == 0)
    if simulated:
        ids = list(draft)
        draft.pop(ids[-1])
        draft[ids[0]] = "Ăn vặt"

    # 3. (Chỉ để demo) "Lỗi cứng đầu": id 23 lần nào cũng sai → thấy replan và gọi người
    stubborn = options.stubborn_error and "23" in draft
    if stubborn:
        draft["23"] = "Đồ dùng"

    time.sleep(options.delay)  # Chỉ để demo: kịp quan sát / nhấn Dừng
    emit("execute_done", step=state["current"], draft=draft, count=len(batch),
         simulated_error=simulated, stubborn_error=stubborn)
    return {"draft": draft}


# #####################################################################
# PHẦN D. VALIDATE — kiểm tra cứng bằng CODE, không hỏi LLM
# ---------------------------------------------------------------------
# Chất lượng agent không vượt quá chất lượng validator. Ba lớp kiểm tra:
#   1. Đủ dòng, không thừa   2. Nhãn thuộc danh mục   3. Luật dòng tiền
# Sau đó router quyết định đi đâu tiếp.
# #####################################################################

def validate_batch(batch: list[dict], draft: dict) -> list[dict]:
    """Chạy 3 kiểm tra, trả về [{"name", "passed", "errors": [{"id", "msg"}]}, ...]."""
    batch_ids = {str(t["id"]) for t in batch}

    # Kiểm tra 1: đủ dòng, không thừa
    completeness = [{"id": i, "msg": f"Thiếu nhãn cho giao dịch id {i}"}
                    for i in sorted(batch_ids - draft.keys(), key=int)]
    completeness += [{"id": None, "msg": f"Có nhãn cho id {i} không thuộc lô này"}
                     for i in sorted(draft.keys() - batch_ids, key=int)]

    # Kiểm tra 2 + 3: từng nhãn phải thuộc danh mục và đúng chiều dòng tiền
    category_errors, cashflow_errors = [], []
    for t in batch:
        i, category = str(t["id"]), draft.get(str(t["id"]))
        if category is None:
            continue
        if category not in CATEGORIES:
            category_errors.append({"id": i, "msg": f"id {i}: nhãn '{category}' không có trong danh mục"})
        elif t["amount"] > 0 and category not in INCOME_CATEGORIES:
            cashflow_errors.append({"id": i, "msg": f"id {i}: tiền vào nhưng gán nhãn '{category}'"})
        elif t["amount"] < 0 and category == "Thu nhập":
            cashflow_errors.append({"id": i, "msg": f"id {i}: tiền ra nhưng gán nhãn 'Thu nhập'"})

    return [{"name": "Đủ dòng, không thừa", "passed": not completeness, "errors": completeness},
            {"name": "Nhãn thuộc danh mục", "passed": not category_errors, "errors": category_errors},
            {"name": "Đúng luật dòng tiền", "passed": not cashflow_errors, "errors": cashflow_errors}]


def route_after_validate(state: AgentState) -> str:
    """ROUTER: sau VALIDATE thì đi đâu? (graph.py dùng hàm này làm cạnh có điều kiện)"""
    if state["passed"]:                              # Pass
        return "reporter" if state["current"] >= len(state["plan"]) else "executor"
    if state["retries"] < MAX_RETRIES:               # Fail, còn lượt thử
        return "executor"
    if state["replan_count"] < MAX_REPLANS:          # Fail, hết lượt thử
        return "planner"
    return "human"                                   # Lập lại quá nhiều → gọi người


ROUTE_REASONS = {  # Giải thích quyết định của router, để hiện trên nhật ký
    ("pass", "executor"): "PASS, còn lô → làm lô tiếp theo",
    ("pass", "reporter"): "PASS, hết lô → lập báo cáo",
    ("fail", "executor"): "FAIL, còn lượt thử → executor làm lại, kèm danh sách lỗi",
    ("fail", "planner"): "FAIL, hết lượt thử → lập lại kế hoạch với lô nhỏ hơn",
    ("fail", "human"): "FAIL, đã lập lại kế hoạch tối đa → dừng, gọi con người",
}


def validator(state: AgentState) -> dict:
    step = state["plan"][state["current"]]
    batch = state["transactions"][step["start"]:step["end"]]
    checks = validate_batch(batch, state["draft"])
    errors = [e for c in checks for e in c["errors"]]

    if not errors:
        # PASS: nhãn tạm → kết quả đã duyệt, chuyển sang lô tiếp theo
        approved = {**state["approved"], **state["draft"]}
        update = {"passed": True, "approved": approved, "draft": {},
                  "current": state["current"] + 1, "retries": 0, "feedback": ""}
    else:
        # FAIL: ghi lỗi cụ thể vào feedback để executor sửa ở lần sau
        update = {"passed": False, "retries": state["retries"] + 1,
                  "feedback": "\n".join(e["msg"] for e in errors)}

    # Hỏi trước router sẽ đi đâu, chỉ để hiển thị cho người xem
    next_node = route_after_validate({**state, **update})
    emit("validate", step=state["current"], passed=not errors, checks=checks, errors=errors,
         count=len(batch), ids=[t["id"] for t in batch],
         approved_count=len(update.get("approved", state["approved"])),
         total=len(state["transactions"]), retries=update["retries"],
         max_retries=MAX_RETRIES, replan_count=state["replan_count"],
         next_node=next_node, reason=ROUTE_REASONS[("pass" if not errors else "fail", next_node)])
    return update


# #####################################################################
# PHẦN E. KẾT THÚC
# #####################################################################

def reporter(state: AgentState) -> dict:
    """Cộng tiền theo nhóm, đối soát với tổng sao kê, ghi file kết quả."""
    txs, approved = state["transactions"], state["approved"]
    totals = {c: 0 for c in CATEGORIES}
    counts = {c: 0 for c in CATEGORIES}
    for t in txs:
        totals[approved[str(t["id"])]] += t["amount"]
        counts[approved[str(t["id"])]] += 1

    statement_total = sum(t["amount"] for t in txs)
    reconciled = sum(totals.values()) == statement_total and len(approved) == len(txs)

    with open(OUTPUT_PATH, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["id", "date", "description", "amount", "category"])
        for t in txs:
            w.writerow([t["id"], t["date"], t["description"], t["amount"], approved[str(t["id"])]])

    summary = {"totals": totals, "counts": counts, "statement_total": statement_total,
               "reconciled": reconciled, "total": len(txs), "file": OUTPUT_PATH.name}
    emit("report", **summary)
    return {"summary": summary}


def human(state: AgentState) -> dict:
    """Human-in-the-loop: sửa mãi không được thì dừng, báo rõ lỗi cho con người."""
    summary = {"stopped": True, "step": state["current"],
               "last_error": state["feedback"], "approved_count": len(state["approved"])}
    emit("human", **summary)
    return {"summary": summary}

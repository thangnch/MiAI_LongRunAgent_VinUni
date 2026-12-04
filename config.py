"""
config.py — Cấu hình, tuỳ chọn demo, State và dữ liệu đầu vào.

Cấu trúc dự án (5 file):
    config.py    ← bạn đang ở đây: hằng số, tuỳ chọn, AgentState, đọc CSV
    nodes.py     Các bước của agent: planner, executor, validator (+ router), reporter, human
    graph.py     Nối graph + checkpoint SQLite + chạy / dừng / chạy tiếp
    app.py       Web server (và chế độ dòng lệnh --cli)
    index.html   Giao diện web
"""

import csv
from dataclasses import dataclass
from pathlib import Path
from typing import TypedDict

from langchain_core.runnables import RunnableConfig

# Đọc biến môi trường từ file .env (OPENAI_API_KEY, MODEL, ...) nằm cạnh file này
try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parent / ".env")
except ImportError:
    pass  # Chưa cài python-dotenv → chỉ dùng biến môi trường của hệ thống


# =====================================================================
# 1. HẰNG SỐ
# =====================================================================

BASE_DIR = Path(__file__).resolve().parent
CSV_PATH = BASE_DIR / "data/transactions.csv"     # Dữ liệu sao kê đầu vào
DB_PATH = BASE_DIR / "db/checkpoints.db"        # Nơi lưu checkpoint
OUTPUT_PATH = BASE_DIR / "data/results.csv"       # File kết quả

# Danh mục nhãn hợp lệ. Validator từ chối mọi nhãn nằm ngoài danh sách này.
CATEGORIES = ["Ăn uống", "Di chuyển", "Mua sắm", "Hoá đơn & tiện ích",
              "Giải trí", "Thu nhập", "Chuyển khoản", "Khác"]
INCOME_CATEGORIES = {"Thu nhập", "Chuyển khoản"}  # Nhãn được phép cho tiền VÀO

MAX_RETRIES = 3        # Mỗi lô được thử lại tối đa 3 lần
MAX_REPLANS = 2        # Lập lại kế hoạch tối đa 2 lần, sau đó gọi con người
BATCH_SIZE = 10        # Số giao dịch mỗi lô
DEFAULT_MODEL = "openai:gpt-4o-mini"   # Đổi bằng biến môi trường MODEL
RECURSION_LIMIT = 300  # Trần số bước của graph, tránh lặp vô tận


# =====================================================================
# 2. TUỲ CHỌN DEMO
# ---------------------------------------------------------------------
# Truyền qua config["configurable"] của LangGraph, nên node nào
# cũng đọc được mà không cần biến toàn cục.
# =====================================================================

@dataclass
class RunOptions:
    mock: bool = True             # True: không gọi LLM thật, dùng luật từ khoá
    simulate_error: bool = False  # True: cố tình làm hỏng lần thử đầu của lô 1
    stubborn_error: bool = False  # True: giao dịch id 23 luôn bị gán sai → replan, gọi người
    delay: float = 0.0            # Số giây nghỉ sau mỗi lô (để kịp xem / nhấn Dừng)


def get_options(config: RunnableConfig) -> RunOptions:
    c = (config or {}).get("configurable", {})
    return RunOptions(mock=bool(c.get("mock", True)),
                      simulate_error=bool(c.get("simulate_error", False)),
                      stubborn_error=bool(c.get("stubborn_error", False)),
                      delay=float(c.get("delay", 0.0)))


# =====================================================================
# 3. STATE: "BỘ NHỚ" CỦA AGENT, NẰM NGOÀI MODEL
# ---------------------------------------------------------------------
# Thứ duy nhất truyền giữa các node, và được checkpointer ghi xuống
# SQLite sau mỗi node → tắt giữa chừng vẫn chạy tiếp được.
# =====================================================================

class AgentState(TypedDict):
    goal: str                 # Mục tiêu bằng lời
    transactions: list[dict]  # Toàn bộ giao dịch
    batch_size: int           # Số giao dịch tối đa mỗi lô
    plan: list[dict]          # PLAN: [{"start": 0, "end": 10, "description": "..."}, ...]
    current: int              # Lô đang làm
    draft: dict               # EXECUTE: nhãn TẠM của lô hiện tại
    approved: dict            # VALIDATE: nhãn ĐÃ DUYỆT {"<id>": "<nhãn>"}
    passed: bool              # Kết quả kiểm tra gần nhất
    feedback: str             # Lỗi cụ thể gửi lại cho executor
    retries: int              # Số lần đã thử lại ở lô hiện tại
    replan_count: int         # Số lần đã lập lại kế hoạch
    summary: dict             # Báo cáo cuối (hoặc lý do dừng)


def initial_state(transactions: list[dict], batch_size: int) -> AgentState:
    return {"goal": "Gán nhóm chi tiêu cho từng giao dịch và lập báo cáo tổng hợp",
            "transactions": transactions, "batch_size": batch_size, "plan": [],
            "current": 0, "draft": {}, "approved": {}, "passed": False, "feedback": "",
            "retries": 0, "replan_count": 0, "summary": {}}


# =====================================================================
# 4. ĐỌC DỮ LIỆU
# =====================================================================

def load_transactions() -> list[dict]:
    """Đọc sao kê. Số tiền âm = tiền ra, dương = tiền vào."""
    with open(CSV_PATH, encoding="utf-8") as f:
        return [{**row, "id": int(row["id"]), "amount": int(row["amount"])}
                for row in csv.DictReader(f)]

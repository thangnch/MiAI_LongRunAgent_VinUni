"""
app.py — Điểm chạy chương trình: giao diện web hoặc dòng lệnh.

Giao diện web:
    python app.py                          → mở http://127.0.0.1:8000

Dòng lệnh:
    python app.py --cli --simulate-error               # chạy mới
    python app.py --cli --delay 2 --thread t2          # chạy chậm, Ctrl+C để ngắt
    python app.py --cli --resume --thread t2           # chạy tiếp từ checkpoint
    python app.py --cli --stubborn-error --thread t3   # xem lập lại kế hoạch + gọi người
    python app.py --cli --llm --thread t4              # dùng LLM thật
"""

import argparse
import json
import os

from config import BASE_DIR, RunOptions
from graph import get_status, request_stop, run


# =====================================================================
# 1. WEB SERVER (FastAPI + Server-Sent Events)
# =====================================================================

def create_web_app():
    from fastapi import FastAPI
    from fastapi.responses import FileResponse, StreamingResponse

    web = FastAPI(title="Long-running Agent Demo")

    @web.get("/")
    def index():
        return FileResponse(BASE_DIR / "index.html")

    @web.get("/api/run")
    def api_run(thread: str, resume: bool = False, llm: bool = False,
                simulate_error: bool = False, stubborn_error: bool = False, delay: float = 0.8):
        """Chạy mới / chạy tiếp; trả về luồng sự kiện, mỗi dòng 'data: {json}'."""
        options = RunOptions(mock=not llm, simulate_error=simulate_error,
                             stubborn_error=stubborn_error, delay=delay)
        stream = (f"data: {json.dumps(e, ensure_ascii=False)}\n\n"
                  for e in run(thread, options, resume))
        return StreamingResponse(stream, media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache"})

    @web.post("/api/stop")
    def api_stop(thread: str):
        return {"ok": request_stop(thread)}

    @web.get("/api/status")
    def api_status(thread: str):
        return get_status(thread)

    return web


# =====================================================================
# 2. DÒNG LỆNH: in mỗi sự kiện thành một dòng log
# =====================================================================

def print_event(e: dict) -> None:
    t = e["type"]
    if t == "start":
        print(f"▶ Bắt đầu thread '{e['thread']}' với {len(e['transactions'])} giao dịch\n")
    elif t == "resume":
        print(f"↻ Tiếp tục '{e['thread']}': đã duyệt {len(e['approved'])}/{len(e['transactions'])}, "
              f"node kế tiếp: {e['next_node']}"
              + (" (đã lưu kết quả, không chạy lại)" if e["next_has_result"] else "") + "\n")
    elif t == "plan":
        print(f"[plan    ] {'LẬP LẠI KẾ HOẠCH, ' if e['replan'] else ''}{len(e['plan'])} lô, "
              f"mỗi lô ≤ {e['batch_size']} giao dịch ({e['source']})")
    elif t == "execute_start":
        print(f"[execute ] lô {e['step'] + 1}/{e['total']}, lần thử {e['attempt']}: "
              f"id {e['ids'][0]}–{e['ids'][-1]}")
    elif t == "execute_done":
        print(f"[execute ] nhận {len(e['draft'])}/{e['count']} nhãn tạm"
              + (" (mô phỏng lỗi: bỏ sót 1 dòng, dùng nhãn lạ)" if e["simulated_error"] else ""))
    elif t == "validate":
        for c in e["checks"]:   # In từng kiểm tra: đạt hay không, lỗi gì
            print(f"[validate] {'✓' if c['passed'] else '✗'} {c['name']}")
            for err in c["errors"]:
                print(f"{'':13}- {err['msg']}")
        result = "PASS" if e["passed"] else f"FAIL (lần {e['retries']}/{e['max_retries']})"
        print(f"[validate] → {result} · đã duyệt {e['approved_count']}/{e['total']}")
        print(f"[router  ] {e['reason']}")
    elif t == "report":
        print(f"[report  ] Hoàn thành {e['total']} giao dịch → {e['file']}")
        for category, amount in e["totals"].items():
            if amount:
                print(f"{'':11}{category:<20}{amount:>15,} VND")
        print(f"{'':11}Đối soát tổng tiền: {'KHỚP' if e['reconciled'] else 'LỆCH'}")
    elif t == "human":
        print(f"[human   ] DỪNG, cần con người xem xét. Lỗi cuối:\n{e['last_error']}")
    elif t == "error":
        print(f"✗ {e['message']}")


# =====================================================================
# 3. ĐIỂM VÀO CHƯƠNG TRÌNH
# =====================================================================

if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Demo long-running agent")
    p.add_argument("--cli", action="store_true", help="Chạy trên dòng lệnh thay vì web")
    p.add_argument("--thread", default="demo-01", help="Mã phiên chạy (thread_id)")
    p.add_argument("--resume", action="store_true", help="Chạy tiếp từ checkpoint")
    p.add_argument("--llm", action="store_true", help="Dùng LLM thật (mặc định: giả lập)")
    p.add_argument("--simulate-error", action="store_true", help="Làm hỏng lần thử đầu của lô 1")
    p.add_argument("--stubborn-error", action="store_true", help="id 23 luôn sai → replan, gọi người")
    p.add_argument("--delay", type=float, default=0.0, help="Số giây nghỉ sau mỗi lô")
    args = p.parse_args()

    if args.cli:
        options = RunOptions(mock=not args.llm, simulate_error=args.simulate_error,
                             stubborn_error=args.stubborn_error, delay=args.delay)
        try:
            for event in run(args.thread, options, args.resume):
                print_event(event)
        except KeyboardInterrupt:
            print(f"\n■ Đã ngắt. Chạy tiếp: python app.py --cli --resume --thread {args.thread}")
    else:
        import uvicorn
        # timeout_graceful_shutdown=1: nhấn Ctrl+C là server tắt ngay sau 1 giây,
        # không chờ agent chạy xong → dùng để demo "sập giữa chừng rồi chạy tiếp"
        uvicorn.run(create_web_app(), host="127.0.0.1", port=8000, timeout_graceful_shutdown=1)
        # Thoát hẳn, không chờ luồng agent đang chạy dở (giống server bị sập).
        # Không mất gì: các bước đã xong đều đã nằm trong checkpoints.db.
        os._exit(0)

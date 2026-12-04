# Demo: Long-running Agent — Plan → Execute → Validate (có giao diện web)

Agent phân loại 50 giao dịch sao kê ngân hàng vào các nhóm chi tiêu rồi lập báo cáo.
Giao diện web hiển thị trực tiếp từng bước: **PLAN** lập kế hoạch → **EXECUTE** gán nhãn từng lô → **VALIDATE** kiểm tra bằng code → làm lại / lập lại kế hoạch / báo cáo / gọi con người.

## Cài đặt & chạy

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

python app.py            # mở http://127.0.0.1:8000
```

Mặc định chạy **giả lập** (không cần API key). Muốn dùng LLM thật: copy `.env.example` thành `.env`, điền `OPENAI_API_KEY`, khởi động lại `python app.py`, rồi tick **LLM thật** trên giao diện.

Chạy bằng dòng lệnh (không cần web): `python app.py --cli --simulate-error` (xem thêm ví dụ ở đầu file `app.py`)

## Kịch bản demo gợi ý

| Muốn cho khán giả thấy | Cách làm trên giao diện |
|---|---|
| Validate bắt lỗi, agent tự sửa | Tick **Mô phỏng lỗi** → ▶ Chạy mới |
| Dừng giữa chừng rồi chạy tiếp từ checkpoint | Độ trễ ~1.5s → ▶ Chạy mới → ■ Dừng ở lô 2–3 → ↻ Chạy tiếp (có thể tắt hẳn server, chạy lại `python app.py`, nhập lại thread rồi bấm Chạy tiếp) |
| Lập lại kế hoạch và gọi con người | Tick **Lỗi cứng đầu** → ▶ Chạy mới |

## Demo "sập giữa chừng rồi chạy tiếp"

1. Kéo **Độ trễ** lên ~1.5s → bấm **▶ Chạy mới**.
2. Khi đang ở lô 3–4: sang terminal nhấn **Ctrl+C** (server tắt sau ~1 giây, giống bị sập).
3. Chạy lại `python app.py` → **F5** trang web. Trang tự đọc checkpoint và báo *"Tìm thấy phiên … đang dở: đã duyệt 30/50"*.
4. Bấm **↻ Chạy tiếp**: agent làm tiếp lô 4, không làm lại lô 1–3 (ô PLAN vẫn "đã chạy 0 lần").

Xem checkpoint đã lưu: `sqlite3 checkpoints.db "select thread_id, count(*) from checkpoints group by thread_id"`

## Cấu trúc (5 file code)

```
demo/
├── config.py     Hằng số, RunOptions, AgentState (bộ nhớ ngoài model), load_transactions()
├── nodes.py      A. công cụ chung (phát sự kiện, LLM, LLM giả lập)
│                 B. planner  C. executor  D. validator + route_after_validate  E. reporter + human
├── graph.py      Nối graph + SqliteSaver, chạy / dừng / chạy tiếp
├── app.py        Web server (FastAPI + SSE), kiêm chạy dòng lệnh với --cli
├── index.html    Giao diện web (CSS + JS nằm luôn trong file)
├── transactions.csv Dữ liệu sao kê mẫu (50 giao dịch)
└── requirements.txt
```

**Thứ tự đọc code gợi ý:** `config.py` → `nodes.py` (B → C → D → E) → `graph.py` → `app.py`.

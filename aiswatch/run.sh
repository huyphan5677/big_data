#!/usr/bin/env bash
# Xử lý dữ liệu từ START_DATE tới hôm qua + chấm điểm bằng mô hình đã train + xuất kết quả.
#   ./run.sh                      dùng START_DATE trong config.env
#   ./run.sh --start 2026-01-01   ghi đè; mọi tham số khác truyền thẳng cho pipeline (xem --help)
#   ./run.sh demo <bundle.tar.gz> chế độ demo: giải nén kết quả có sẵn (không cần tải/Spark)

# Dừng ngay khi có lỗi (-e), khi dùng biến chưa gán (-u), hoặc khi một vế của "a | b" lỗi
set -euo pipefail

# Chuyển vào thư mục chứa script này
cd "$(dirname "$0")"

# Đọc config.env. "set -a" làm mọi biến gán trong lúc đó tự được export
# (chương trình Python con đọc được); "set +a" tắt lại chế độ này.
set -a
source config.env
set +a

# Cho Python tìm thấy gói aiswatch và thư mục shims
export PYTHONPATH="$PWD:$PWD/shims"

# Thư mục ghi log
mkdir -p "$AISWATCH_DATA/logs"

# Chế độ demo: tham số đầu là "demo" thì chỉ giải nén file kết quả ($2) rồi thoát.
# ${1:-} nghĩa là "tham số 1, rỗng nếu không có" (tránh lỗi do set -u)
if [ "${1:-}" = demo ]; then
  tar -xzf "$2" -C "$AISWATCH_DATA"     # -x giải nén, -z dạng gzip, -f file, -C thư mục đích
  echo "Đã giải nén kết quả demo vào $AISWATCH_DATA"
  exit 0
fi

# Mảng tham số cho pipeline
ARGS=(--start "$START_DATE" --mode "$AISWATCH_MODE")

# Nếu config có SCORE_FROM (không rỗng) thì thêm tham số --score-from
if [ -n "${SCORE_FROM:-}" ]; then
  ARGS+=(--score-from "$SCORE_FROM")
fi

# Chạy pipeline với các tham số trên, cộng thêm mọi tham số người dùng gõ ("$@").
# 2>&1 gộp lỗi vào output; tee -a vừa in ra màn hình vừa ghi nối vào file log.
.venv/bin/python -m aiswatch.pipeline "${ARGS[@]}" "$@" 2>&1 | tee -a "$AISWATCH_DATA/logs/pipeline.log"

#!/usr/bin/env bash
# Chạy 2 giao diện: viz (trang giám sát, tĩnh) và app (kết quả mô hình, Streamlit).
#   ./serve.sh viz | ./serve.sh app | ./serve.sh   (cả hai, nền trước)

# Dừng ngay khi có lỗi (-e), khi dùng biến chưa gán (-u), hoặc khi một vế của "a | b" lỗi
set -euo pipefail

# Chuyển vào thư mục chứa script này
cd "$(dirname "$0")"

# Đọc config.env và export mọi biến trong đó (xem giải thích trong run.sh)
set -a
source config.env
set +a

# Cho Python tìm thấy gói aiswatch và thư mục shims
export PYTHONPATH="$PWD:$PWD/shims"

# Hàm viz: phục vụ thư mục web/ bằng web server có sẵn của Python.
# "exec" thay hẳn shell bằng tiến trình Python (tín hiệu dừng đi thẳng tới Python).
viz() {
  exec .venv/bin/python -m http.server "$PORT_VIZ" \
    --bind "$BIND" \
    --directory "$AISWATCH_DATA/web"
}

# Hàm app: chạy giao diện Streamlit app/app.py
#   --server.address / --server.port : nghe ở địa chỉ và cổng nào
#   --server.headless true           : không tự mở trình duyệt
#   --browser.gatherUsageStats false : không gửi thống kê sử dụng
app() {
  exec .venv/bin/python -m streamlit run app/app.py \
    --global.developmentMode false \
    --server.address "$BIND" \
    --server.port "$PORT_APP" \
    --server.headless true \
    --browser.gatherUsageStats false
}

# Chọn việc theo tham số đầu tiên; không có tham số thì mặc định là "both"
case "${1:-both}" in
  viz)
    viz
    ;;
  app)
    app
    ;;
  both)
    # (viz) & : chạy viz trong shell con, ở nền
    # (app) & : chạy app trong shell con, ở nền
    # wait    : chờ cả hai kết thúc (Ctrl+C để dừng)
    (viz) &
    (app) &
    wait
    ;;
esac

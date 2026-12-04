#!/usr/bin/env bash
# Cài môi trường: venv + thư viện. Không train gì cả.
# Cách chạy:  ./install.sh      (hoặc PYTHON=python3.12 ./install.sh để chọn bản Python)

# Dừng ngay khi có lỗi (-e), khi dùng biến chưa gán (-u), hoặc khi một vế của "a | b" lỗi
set -euo pipefail

# Chuyển vào thư mục chứa script này, để chạy từ đâu cũng được
cd "$(dirname "$0")"

# Spark cần Java. "command -v java" tìm lệnh java; không thấy thì báo và thoát
if ! command -v java >/dev/null; then
  echo "Thiếu Java 17+ (vd: sudo apt install openjdk-17-jre-headless)"
  exit 1
fi
# In phiên bản Java (java -version in ra stderr nên cần 2>&1 để head đọc được)
java -version 2>&1 | head -1

# Dùng biến PYTHON nếu có, không thì dùng python3
PY=${PYTHON:-python3}

# Kiểm tra Python >= 3.10; sai thì assert báo lỗi và script dừng (nhờ set -e)
$PY -c 'import sys; assert sys.version_info >= (3, 10), "cần Python >= 3.10"'

# Tạo môi trường ảo .venv và cài thư viện vào đó (-q: ít in ra)
$PY -m venv .venv
.venv/bin/pip install --upgrade pip -q
.venv/bin/pip install -r requirements.txt -q

# Chưa có config.env thì chép từ file mẫu
if [ ! -f config.env ]; then
  cp config.env.example config.env
fi

echo "Xong. Sửa config.env rồi chạy ./run.sh (xử lý + chấm điểm) và ./serve.sh (2 giao diện)."

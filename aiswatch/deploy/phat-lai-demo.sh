#!/usr/bin/env bash
# Phát lại một ngày AIS của bộ live vào Kafka để xem lớp speed chạy trực tiếp.
# Mặc định ngày 2026-03-30, tua nhanh ×50 (1 ngày ≈ 29 phút). Ví dụ: deploy/phat-lai-demo.sh 2026-03-30 100
set -euo pipefail

# Tham số 1: ngày cần phát lại; tham số 2: tốc độ tua
DAY=${1:-2026-03-30}
SPEED=${2:-50}

# Producer đọc quỹ đạo từ web/data/day/<ngày>.json: tải file đó từ bucket aiswatch-live về pod toolbox
kubectl -n aiswatch exec deploy/toolbox -- python -m aiswatch.storage pull "web/data/day/$DAY.json"

# Gửi bản tin vào topic ais.positions; Spark đọc, ghi alerts + vessel_state vào MongoDB aiswatch_live
kubectl -n aiswatch exec deploy/toolbox -- python -m aiswatch.producer --day "$DAY" --speed "$SPEED"

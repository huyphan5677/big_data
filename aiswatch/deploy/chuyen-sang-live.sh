#!/usr/bin/env bash
# Chuyển cả hệ thống sang một nguồn dữ liệu: bucket aiswatch-live + MongoDB aiswatch_live.
# Chạy trên laptop, trong thư mục aiswatch/, khi 3 VM của cụm đã bật.
# Bucket "aiswatch" và db "aiswatch" (bộ demo cũ) KHÔNG bị xoá: muốn quay lại chỉ cần sửa 00-config.yaml rồi chạy lại.

# Dừng ngay khi một lệnh lỗi (-e), khi dùng biến chưa đặt (-u), khi lệnh giữa ống | lỗi (pipefail)
set -euo pipefail

# Phiên bản image mới: có /api/live và trang web đọc MongoDB
TAG=0.4.0

# --- 1. Build image và đẩy lên registry của cụm ---------------------------------
# Build từ Dockerfile ở thư mục hiện tại
docker build -t localhost:5000/aiswatch:$TAG .
# Đẩy lên registry (cụm kéo về qua địa chỉ 10.10.0.10:30500)
docker push localhost:5000/aiswatch:$TAG
# Xoá bản trên laptop cho đỡ tốn đĩa
docker rmi localhost:5000/aiswatch:$TAG

# --- 2. Đổi cấu hình chung sang bộ live -----------------------------------------
# ConfigMap aiswatch-config: S3_BUCKET=aiswatch-live, MONGO_DB=aiswatch_live, AISWATCH_MODE=live
kubectl apply -f deploy/base/00-config.yaml

# --- 3. Triển khai lại các pod dùng image mới + cấu hình mới --------------------
# toolbox: pod để chạy lệnh tay (producer, storage...)
kubectl apply -f deploy/base/20-toolbox.yaml
# viz (trang giám sát + API) và results (Streamlit)
kubectl apply -f deploy/base/30-web.yaml
# stream: Spark Structured Streaming ghi cảnh báo vào db mới
kubectl apply -f deploy/speed/20-stream.yaml
# Chờ từng deployment chạy xong (tối đa 10 phút mỗi cái)
for d in toolbox viz results stream; do
  kubectl -n aiswatch rollout status deploy/$d --timeout=600s
done

# --- 4. Đưa trang web mới lên bucket aiswatch-live -------------------------------
# Image có sẵn web/index.html mới ở /opt/aiswatch; chép vào /data/web rồi đẩy lên S3.
# Container sync của viz sẽ tự kéo về trong vòng 60 giây.
kubectl -n aiswatch exec deploy/toolbox -- sh -c '
  mkdir -p /data/web &&
  cp /opt/aiswatch/web/index.html /data/web/index.html &&
  python -m aiswatch.storage push web/index.html'

# --- 5. Tạo index MongoDB cho db aiswatch_live (có index mới cho /api/live) -----
kubectl -n aiswatch exec deploy/toolbox -- python -c 'from aiswatch import serving; serving.ensure_indexes(); print("index ok")'

# --- 6. Kiểm tra -----------------------------------------------------------------
# Biến môi trường mà pod viz thực sự nhận được
kubectl -n aiswatch exec deploy/viz -c web -- sh -c 'echo "$S3_BUCKET $MONGO_DB $AISWATCH_MODE"'
# Gọi thử 3 API từ bên trong pod viz (không cần mật khẩu Ingress)
kubectl -n aiswatch exec -i deploy/viz -c web -- python - <<'EOF'
import json, urllib.request
for path in ['/api/watchlist?day=2026-03-30', '/api/alerts?day=2026-03-30', '/api/live']:
    x = json.load(urllib.request.urlopen('http://127.0.0.1:8501' + path))
    # watchlist, alerts là danh sách; live là {t, vessels}
    n = len(x) if isinstance(x, list) else len(x['vessels'])
    print(path, '->', n, 'dòng')
EOF

echo "Xong. Mở http://monitor.aiswatch.lab/?day=2026-03-30 rồi chạy deploy/phat-lai-demo.sh"

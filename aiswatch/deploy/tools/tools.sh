#!/usr/bin/env bash
# Dựng giao diện xem trực quan cho Kafka, MongoDB, SeaweedFS, Registry, PostgreSQL, Prometheus, Alertmanager.
# Chạy từ thư mục aiswatch/:  bash deploy/tools/tools.sh
set -euo pipefail

# Thư mục chứa script này
DIR="$(cd "$(dirname "$0")" && pwd)"

# 1. Chép secret mật khẩu web (htpasswd) từ aiswatch sang monitoring và airflow,
#    vì Middleware của Traefik chỉ đọc được secret cùng namespace
for NS in monitoring airflow
do
  kubectl -n aiswatch get secret web-basic-auth -o json \
    | python3 -c '
import json, sys
s = json.load(sys.stdin)
s["metadata"] = {"name": "web-basic-auth", "namespace": sys.argv[1]}   # bỏ uid, resourceVersion cũ
print(json.dumps(s))' "$NS" \
    | kubectl apply -f -
done

# 2. Dựng các giao diện
kubectl apply -f "$DIR/10-ui-aiswatch.yaml"
kubectl apply -f "$DIR/20-ui-other.yaml"

# 3. Chờ các pod giao diện sẵn sàng
kubectl -n aiswatch rollout status deploy/kafka-ui --timeout=300s
kubectl -n aiswatch rollout status deploy/mongo-express --timeout=300s
kubectl -n aiswatch rollout status deploy/registry-ui --timeout=300s
kubectl -n airflow rollout status deploy/pgweb --timeout=300s

# 4. Nhắc thêm tên miền vào /etc/hosts nếu chưa có
HOSTS="kafka mongo s3 seaweed registry postgres prometheus alertmanager"
for H in $HOSTS
do
  if ! grep -q "$H.aiswatch.lab" /etc/hosts
  then
    echo "Chưa có $H.aiswatch.lab trong /etc/hosts"
  fi
done

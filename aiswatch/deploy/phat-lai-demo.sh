#!/usr/bin/env bash
# Phát trực tiếp một ngày AIS qua Kafka, giống bấm nút "Phát trực tiếp" trên trang giám sát.
# Hệ thống tự đặt lại trước khi phát: xoá cảnh báo, vị trí cũ của ngày đó và checkpoint của Spark.
# Ví dụ: deploy/phat-lai-demo.sh 2026-03-30 100
set -euo pipefail

# Tham số 1: ngày cần phát; tham số 2: tốc độ tua (50, 100, 200 hoặc 500)
DAY=${1:-2026-03-30}
SPEED=${2:-50}

# Gọi API ngay trong pod viz nên không cần mật khẩu web; producer chạy trong pod này
kubectl -n aiswatch exec -i deploy/viz -c web -- python - "$DAY" "$SPEED" <<'PY'
import json, sys, time, urllib.error, urllib.request
URL = 'http://127.0.0.1:8501/api/replay'
body = json.dumps(dict(action='start', day=sys.argv[1], speed=int(sys.argv[2]))).encode()
try:
    urllib.request.urlopen(urllib.request.Request(URL, body, {'Content-Type': 'application/json'}))
except urllib.error.HTTPError as e:
    sys.exit('Không phát được: ' + json.load(e)['error'])
# Theo dõi tới khi xong. Ctrl+C chỉ ngừng theo dõi; muốn dừng phát thì bấm "Dừng phát" trên web
while True:
    x = json.load(urllib.request.urlopen(URL))
    print(x['state'], x.get('sent'), '/', x.get('total'), flush=True)
    if x['state'] not in ('preparing', 'running'): sys.exit(x['state'] != 'done')
    time.sleep(10)
PY

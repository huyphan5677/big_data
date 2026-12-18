#!/usr/bin/env bash
# Tắt êm toàn bộ hệ thống aiswatch: dừng phát trực tiếp (nếu đang phát) rồi tắt 3 máy ảo.
# Dữ liệu (MongoDB, S3, Kafka) nằm trên ổ đĩa máy ảo nên vẫn còn khi bật lại.
# Cách chạy (trong thư mục aiswatch/):  bash deploy/cluster/tat-he-thong.sh

# -e: dừng ngay khi một lệnh lỗi
# -u: báo lỗi khi dùng biến chưa gán
# -o pipefail: trong "a | b", nếu a lỗi thì cả dòng tính là lỗi
set -euo pipefail

V="virsh -c qemu:///system"      # viết tắt: lệnh virsh nối tới libvirt cấp hệ thống
VMS=(worker-1 worker-2 cp-1)     # thứ tự tắt: 2 worker trước, máy điều khiển cp-1 sau cùng
CHO_TOI_DA=180                   # số giây tối đa chờ các máy tắt hẳn

# ---------------------------------------------------------------------------
# 1. Dừng phát trực tiếp nếu đang phát (giống bấm "■ Dừng phát" trên web)
# ---------------------------------------------------------------------------
echo "== Bước 1: dừng phát trực tiếp (nếu có)"
# Gọi API trong pod viz; --request-timeout để không treo khi cụm đã tắt sẵn
# "|| echo ..." : nếu lệnh lỗi (cụm không chạy) thì chỉ báo, không dừng script
kubectl --request-timeout=10s -n aiswatch exec -i deploy/viz -c web -- python - <<'PY' \
  || echo "   Không gọi được API (cụm có thể đã tắt) - bỏ qua"
import json, urllib.request
URL = 'http://127.0.0.1:8501/api/replay'
# Đọc trạng thái hiện tại
state = json.load(urllib.request.urlopen(URL))['state']
if state in ('preparing', 'running'):
    # Đang phát thì gửi lệnh dừng
    body = json.dumps({'action': 'stop'}).encode()
    urllib.request.urlopen(urllib.request.Request(URL, body, {'Content-Type': 'application/json'}))
    print('   Đã dừng phát')
else:
    print('   Không có lượt phát nào đang chạy')
PY

# ---------------------------------------------------------------------------
# 2. Gửi lệnh tắt êm tới từng máy ảo (giống bấm nút nguồn một lần)
# ---------------------------------------------------------------------------
echo "== Bước 2: gửi lệnh tắt tới các máy ảo"
for vm in "${VMS[@]}"; do
  # Đọc trạng thái máy: "running", "shut off", ...
  if [ "$($V domstate "$vm")" = "running" ]; then
    $V shutdown "$vm" >/dev/null     # tắt êm: hệ điều hành trong máy tự đóng chương trình
    echo "   $vm: đang tắt..."
  else
    echo "   $vm: đã tắt sẵn"
  fi
  sleep 3                            # cách nhau vài giây để worker tắt trước cp-1
done

# ---------------------------------------------------------------------------
# 3. Chờ đến khi cả 3 máy tắt hẳn
# ---------------------------------------------------------------------------
echo "== Bước 3: chờ các máy tắt hẳn (tối đa ${CHO_TOI_DA}s)"
for ((giay = 0; giay < CHO_TOI_DA; giay += 5)); do
  # Đếm số máy vẫn còn chạy (grep -c đếm dòng khớp; "|| true" vì đếm 0 thì grep trả mã lỗi)
  con_chay=$($V list --name --state-running | grep -c -E '^(cp-1|worker-1|worker-2)$' || true)
  if [ "$con_chay" -eq 0 ]; then
    echo "   Cả 3 máy đã tắt sau khoảng ${giay}s"
    $V list --all                    # in bảng trạng thái cuối cùng
    exit 0                           # xong, thoát thành công
  fi
  sleep 5                            # chưa xong thì đợi thêm 5 giây
done

# Quá thời gian mà vẫn có máy chạy: chỉ báo, không tự rút điện để tránh hỏng dữ liệu
echo "!! Sau ${CHO_TOI_DA}s vẫn còn máy chưa tắt:"
$V list --state-running
echo "   Chạy lại script này, hoặc nếu máy treo hẳn thì rút điện máy đó:"
echo "   virsh -c qemu:///system destroy <tên-máy>"
exit 1

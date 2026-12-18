#!/usr/bin/env bash
# Bật lại toàn bộ hệ thống aiswatch: bật 3 máy ảo, chờ Kubernetes và các pod sẵn sàng,
# rồi kiểm tra trang giám sát http://monitor.aiswatch.lab/ trả về được.
# Cách chạy (trong thư mục aiswatch/):  bash deploy/cluster/bat-he-thong.sh

# -e: dừng ngay khi một lệnh lỗi
# -u: báo lỗi khi dùng biến chưa gán
# -o pipefail: trong "a | b", nếu a lỗi thì cả dòng tính là lỗi
set -euo pipefail

V="virsh -c qemu:///system"      # viết tắt: lệnh virsh nối tới libvirt cấp hệ thống
VMS=(cp-1 worker-1 worker-2)     # thứ tự bật: máy điều khiển cp-1 trước, 2 worker sau
NS=aiswatch                      # namespace Kubernetes chứa các pod của dự án
WEB=http://monitor.aiswatch.lab/ # trang giám sát dùng để kiểm tra cuối cùng

# ---------------------------------------------------------------------------
# 1. Bật các máy ảo
# ---------------------------------------------------------------------------
echo "== Bước 1: bật các máy ảo"
for vm in "${VMS[@]}"; do
  # Đọc trạng thái máy: "running", "shut off", ...
  if [ "$($V domstate "$vm")" = "running" ]; then
    echo "   $vm: đang chạy sẵn"
  else
    $V start "$vm" >/dev/null        # bật máy
    echo "   $vm: đã bật"
  fi
done

# ---------------------------------------------------------------------------
# 2. Chờ API của Kubernetes trên cp-1 trả lời (tối đa 5 phút)
# ---------------------------------------------------------------------------
echo "== Bước 2: chờ Kubernetes khởi động"
for ((giay = 0; ; giay += 5)); do
  # Hỏi thử danh sách máy; trả lời được nghĩa là API đã lên
  if kubectl --request-timeout=5s get nodes >/dev/null 2>&1; then
    echo "   API đã trả lời sau khoảng ${giay}s"
    break                            # thoát vòng chờ
  fi
  if [ "$giay" -ge 300 ]; then       # quá 5 phút thì báo lỗi và dừng
    echo "!! Sau 5 phút Kubernetes vẫn chưa trả lời. Thử: ssh cp-1 'sudo systemctl status kubelet'"
    exit 1
  fi
  sleep 5                            # chưa được thì đợi thêm 5 giây
done

# Chờ cả 3 máy ở trạng thái Ready (máy sẵn sàng nhận pod)
kubectl wait --for=condition=Ready node --all --timeout=300s

# ---------------------------------------------------------------------------
# 3. Chờ các pod của dự án sẵn sàng
# ---------------------------------------------------------------------------
echo "== Bước 3: chờ các pod sẵn sàng (Streamlit thường lên chậm nhất)"
# Chờ mọi Deployment trong namespace chạy đủ số pod (viz, stream, results, ...)
kubectl -n "$NS" wait --for=condition=Available deployment --all --timeout=600s

# Liệt kê các pod còn lỗi ở mọi namespace (bỏ qua pod đang Running hoặc đã Completed)
# "|| true": không có dòng nào khớp thì grep trả mã lỗi, nhưng đó là trường hợp tốt
loi=$(kubectl get pods -A --no-headers | grep -v -E 'Running|Completed' || true)
if [ -n "$loi" ]; then
  echo "   Lưu ý: vẫn còn pod chưa ổn, có thể đang khởi động lại, chờ thêm rồi kiểm tra:"
  echo "$loi"
fi

# ---------------------------------------------------------------------------
# 4. Kiểm tra trang giám sát
# ---------------------------------------------------------------------------
echo "== Bước 4: kiểm tra $WEB"
# Nạp mật khẩu web từ file bí mật (không in ra màn hình)
source ~/aiswatch-secrets.env
# Hỏi trang web, chỉ lấy mã HTTP (200 là được); thử lại vài lần vì Traefik có thể lên chậm
for lan in 1 2 3 4 5 6; do
  ma=$(curl -s -o /dev/null -w '%{http_code}' -u "admin:$WEB_PASSWORD" "$WEB" || true)
  [ "$ma" = "200" ] && break         # được 200 thì thôi thử
  sleep 10                           # chưa được thì đợi 10 giây rồi thử lại
done
echo "   Mã trả về: $ma"

# ---------------------------------------------------------------------------
# 5. Mở lại đường hầm tới registry (chỉ cần khi build/đẩy image mới)
# ---------------------------------------------------------------------------
echo "== Bước 5: đường hầm registry localhost:5000"
# ss -ltn liệt kê cổng đang mở trên laptop; có :5000 nghĩa là đường hầm còn
if ss -ltn | grep -q ':5000 '; then
  echo "   Đã mở sẵn"
else
  # -f: chạy nền, -N: không mở shell, -L: chuyển cổng 5000 của laptop tới registry trên cp-1
  ssh -fNL 5000:10.10.0.10:30500 cp-1 && echo "   Đã mở"
fi

# Kết luận
if [ "$ma" = "200" ]; then
  echo "== XONG: mở $WEB để dùng"
else
  echo "!! Trang web chưa trả về 200. Xem: kubectl -n $NS get pods"
  exit 1
fi

#!/usr/bin/env bash
# Kiểm tra nền tảng của người A trước khi người B nhận bàn giao.
# Mỗi mục in [ĐẠT] hoặc [LỖI] kèm gợi ý; cuối cùng in tổng số lỗi.
# Cách chạy (trong thư mục aiswatch/):  bash deploy/cluster/check-handoff-a.sh
# Script chỉ ĐỌC trạng thái, không sửa gì trên cụm (trừ việc mở lại tunnel registry nếu đang đóng).

# Không dùng "set -e": một mục lỗi thì vẫn kiểm tra tiếp các mục sau.
# -u: báo lỗi khi dùng biến chưa gán.
set -u

LOI=0   # đếm số mục bị lỗi

# Hàm so sánh giá trị thực tế với giá trị mong đợi rồi in kết quả.
#   $1: tên mục kiểm tra
#   $2: giá trị thực tế
#   $3: giá trị mong đợi
#   $4: gợi ý cách sửa khi lỗi
check() {
  if [ "$2" = "$3" ]; then
    echo "  [ĐẠT] $1"
  else
    echo "  [LỖI] $1: được '$2', mong đợi '$3'"
    echo "        -> $4"
    LOI=$((LOI + 1))   # tăng biến đếm lỗi thêm 1
  fi
}

# ---------------------------------------------------------------------------
echo "1. Git"
# ---------------------------------------------------------------------------
# A đã gắn tag bàn giao chưa
TAG=$(git tag -l handoff-A)
check "Có tag handoff-A" "$TAG" "handoff-A" \
  "A chưa làm bước 14 (commit + git tag handoff-A)"

# Không có file bí mật nào bị đưa vào git
# grep -c đếm số dòng khớp; -E cho phép dùng biểu thức (a|b)
BI_MAT=$(git ls-files | grep -cE '(^|/)(aiswatch-secrets\.env|config\.env|admin\.conf)$')
check "Không có file bí mật trong git" "$BI_MAT" "0" \
  "Gỡ file khỏi git (git rm --cached <file>) và đổi mật khẩu"

# ---------------------------------------------------------------------------
echo "2. Node (bước 3-5 của A)"
# ---------------------------------------------------------------------------
# Không vào được cụm thì các mục sau đều vô nghĩa: dừng luôn
if ! kubectl get nodes >/dev/null 2>&1; then
  echo "  [LỖI] kubectl không kết nối được cụm"
  echo "        -> Bật 3 VM (virsh -c qemu:///system start cp-1 ...) và kiểm tra ~/.kube/config"
  exit 1
fi

# Đếm node có cột STATUS (cột 2) đúng bằng "Ready"
READY=$(kubectl get nodes --no-headers 2>/dev/null | awk '$2 == "Ready"' | wc -l)
check "3 node Ready" "$READY" "3" \
  "Bật VM: virsh -c qemu:///system start <tên>; xem journalctl -u kubelet trên node lỗi"

# Nhãn vai trò: -L thêm cột nhãn; awk '{print $NF}' lấy cột cuối cùng
ROLE_W1=$(kubectl get node worker-1 -L aiswatch/role --no-headers 2>/dev/null | awk '{print $NF}')
check "worker-1 có nhãn compute" "$ROLE_W1" "compute" \
  "kubectl label node worker-1 aiswatch/role=compute --overwrite"

ROLE_W2=$(kubectl get node worker-2 -L aiswatch/role --no-headers 2>/dev/null | awk '{print $NF}')
check "worker-2 có nhãn storage" "$ROLE_W2" "storage" \
  "kubectl label node worker-2 aiswatch/role=storage --overwrite"

# Calico báo Available=True
CALICO=$(kubectl get tigerastatus calico \
  -o jsonpath='{.status.conditions[?(@.type=="Available")].status}' 2>/dev/null)
check "Mạng pod Calico sẵn sàng" "$CALICO" "True" \
  "kubectl describe tigerastatus calico"

# ---------------------------------------------------------------------------
echo "3. Pod và volume"
# ---------------------------------------------------------------------------
# Số pod KHÔNG ở trạng thái Running hoặc Completed (-E: dùng dấu |, -v: lấy dòng không khớp)
POD_XAU=$(kubectl get pods -A --no-headers 2>/dev/null | grep -Ev 'Running|Completed' | wc -l)
check "Mọi pod Running/Completed" "$POD_XAU" "0" \
  "kubectl get pods -A | grep -Ev 'Running|Completed' rồi kubectl describe pod <tên>"

# Số PVC chưa Bound (-c đếm, -v lấy dòng không chứa "Bound")
PVC_XAU=$(kubectl get pvc -A --no-headers 2>/dev/null | grep -vc Bound)
check "Mọi PVC đã Bound" "$PVC_XAU" "0" \
  "kubectl get pvc -A; PVC Pending thường do thiếu StorageClass local-path"

# ---------------------------------------------------------------------------
echo "4. Dịch vụ nền (bước 6 của A)"
# ---------------------------------------------------------------------------
# StorageClass local-path là mặc định (dấu \. trong jsonpath là dấu chấm thật trong tên annotation)
SC=$(kubectl get sc local-path \
  -o jsonpath='{.metadata.annotations.storageclass\.kubernetes\.io/is-default-class}' 2>/dev/null)
check "StorageClass local-path mặc định" "$SC" "true" \
  "Chạy lại lệnh kubectl patch storageclass local-path ở bước 6"

# metrics-server trả số liệu cho cả 3 node
TOP=$(kubectl top nodes --no-headers 2>/dev/null | wc -l)
check "kubectl top thấy 3 node" "$TOP" "3" \
  "kubectl -n kube-system logs deploy/metrics-server"

# Traefik nhận IP 10.10.0.200 từ MetalLB
LB=$(kubectl -n traefik get svc traefik -o jsonpath='{.status.loadBalancer.ingress[0].ip}' 2>/dev/null)
check "Traefik có IP 10.10.0.200" "$LB" "10.10.0.200" \
  "kubectl -n metallb-system get ipaddresspool; thiếu thì apply deploy/cluster/metallb-pool.yaml"

# /etc/hosts của laptop đã trỏ các tên *.aiswatch.lab
HOSTS=$(grep -c 'monitor.aiswatch.lab' /etc/hosts)
check "/etc/hosts có monitor.aiswatch.lab" "$HOSTS" "1" \
  "Chạy lại phần thêm /etc/hosts ở bước 11"

# ---------------------------------------------------------------------------
echo "5. Registry và image (bước 7-8 của A)"
# ---------------------------------------------------------------------------
# Tunnel tới registry chưa mở thì mở lại
if ! curl -fs http://localhost:5000/v2/ >/dev/null; then
  ssh -fNL 5000:10.10.0.10:30500 cp-1
  sleep 2
fi

# Registry có image aiswatch tag 0.1.0
TAGS=$(curl -s http://localhost:5000/v2/aiswatch/tags/list)
CO_TAG=$(echo "$TAGS" | grep -c '"0.1.0"')
check "Registry có aiswatch:0.1.0" "$CO_TAG" "1" \
  "Build và push lại image ở bước 8"

# ---------------------------------------------------------------------------
echo "6. Cấu hình và bí mật (bước 9 của A)"
# ---------------------------------------------------------------------------
# Đếm số tài nguyên tồn tại; thiếu cái nào thì số nhỏ hơn 4
CFG=$(kubectl -n aiswatch get \
  configmap/aiswatch-config \
  secret/aiswatch-secrets \
  secret/seaweedfs-s3 \
  secret/web-basic-auth \
  -o name 2>/dev/null | wc -l)
check "ConfigMap + 3 Secret trong aiswatch" "$CFG" "4" \
  "Chạy lại lệnh tạo Secret còn thiếu ở bước 9"

GRAF=$(kubectl -n monitoring get secret grafana-admin -o name 2>/dev/null | wc -l)
check "Secret grafana-admin" "$GRAF" "1" \
  "Chạy lại lệnh tạo grafana-admin ở bước 9"

# Quyền file mật khẩu phải là 600 (chỉ chủ sở hữu đọc/ghi)
PERM=$(stat -c '%a' ~/aiswatch-secrets.env 2>/dev/null)
check "~/aiswatch-secrets.env quyền 600" "$PERM" "600" \
  "chmod 600 ~/aiswatch-secrets.env"

# ---------------------------------------------------------------------------
echo "7. Kho S3 và dữ liệu demo (bước 10 của A)"
# ---------------------------------------------------------------------------
# Đếm file trong bucket aiswatch từ bên trong pod toolbox
SO_FILE=$(kubectl -n aiswatch exec -i deploy/toolbox -- python - 2>/dev/null <<'EOF'
from aiswatch import storage as s
web = sum(1 for _ in s.objects('web/'))            # số file dưới web/
data = sum(1 for _ in s.objects('data/'))          # số file dưới data/
day = sum(1 for _ in s.objects('web/data/day/'))   # số file JSON theo ngày
print(web + data, day)
EOF
)
check "Bucket có 191 file, 182 file ngày" "$SO_FILE" "191 182" \
  "Pod seaweedfs-0 có chạy không; thiếu file thì push lại dữ liệu demo"

# ---------------------------------------------------------------------------
echo "8. Giao diện và đăng nhập (bước 11 của A)"
# ---------------------------------------------------------------------------
# Đọc WEB_PASSWORD từ file bí mật (2>/dev/null: thiếu file thì bỏ qua, mục dưới sẽ báo lỗi)
source ~/aiswatch-secrets.env 2>/dev/null
WEB_PASSWORD=${WEB_PASSWORD:-}   # chưa có biến thì gán rỗng, tránh lỗi do set -u

for u in monitor results; do
  # -w '%{http_code}' chỉ in mã HTTP; -o /dev/null bỏ nội dung trang
  KHONG_MK=$(curl -s -o /dev/null -w '%{http_code}' "http://$u.aiswatch.lab/")
  CO_MK=$(curl -s -o /dev/null -w '%{http_code}' -u "admin:$WEB_PASSWORD" "http://$u.aiswatch.lab/")
  check "$u.aiswatch.lab: 401 khi không mật khẩu, 200 khi có" "$KHONG_MK $CO_MK" "401 200" \
    "404: kubectl -n aiswatch get ingress; 502/503: xem pod viz hoặc results"
done

# ---------------------------------------------------------------------------
echo "9. Giám sát (bước 12 của A)"
# ---------------------------------------------------------------------------
# awk: ở dòng bắt đầu bằng "STATUS:" thì in cột thứ 2
HELM=$(helm -n monitoring status monitoring 2>/dev/null | awk '/^STATUS:/ {print $2}')
check "Helm release monitoring đã deployed" "$HELM" "deployed" \
  "helm -n monitoring list; cài lại theo bước 12"

RULE=$(kubectl -n aiswatch get prometheusrule aiswatch-infra -o name 2>/dev/null)
check "Có rule cảnh báo aiswatch-infra" "$RULE" "prometheusrule.monitoring.coreos.com/aiswatch-infra" \
  "kubectl apply -f deploy/base/50-alerts.yaml"

GRAFANA=$(curl -s -o /dev/null -w '%{http_code}' http://grafana.aiswatch.lab/login)
check "Grafana mở được" "$GRAFANA" "200" \
  "kubectl -n monitoring get pods; xem pod grafana"

# ---------------------------------------------------------------------------
echo
if [ "$LOI" -eq 0 ]; then
  echo "KẾT QUẢ: 0 lỗi. Nền tảng của A sẵn sàng, B nhận bàn giao được."
else
  echo "KẾT QUẢ: $LOI lỗi. Báo lại A sửa các mục [LỖI], chưa nhận bàn giao."
fi

# Mã thoát của script = số lỗi (0 = thành công)
exit "$LOI"

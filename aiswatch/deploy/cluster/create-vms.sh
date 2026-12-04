#!/usr/bin/env bash
# Tạo 3 VM Ubuntu 24.04 trên laptop bằng KVM. Chạy lại an toàn: VM đã có thì bỏ qua.
# Cách chạy (trong thư mục aiswatch/):  bash deploy/cluster/create-vms.sh

# -e: dừng ngay khi một lệnh lỗi
# -u: báo lỗi khi dùng biến chưa gán
# -o pipefail: trong "a | b", nếu a lỗi thì cả dòng tính là lỗi
set -euo pipefail

# ---------------------------------------------------------------------------
# 1. Các biến cấu hình
# ---------------------------------------------------------------------------
IMG_DIR=/var/lib/libvirt/images/aiswatch          # thư mục chứa đĩa của các VM
BASE=noble-server-cloudimg-amd64.img              # tên file image gốc Ubuntu 24.04 (noble)
URL=https://cloud-images.ubuntu.com/noble/current # nơi tải image gốc
PUB="$HOME/.ssh/id_ed25519.pub"                   # khoá SSH công khai của laptop, sẽ chép vào VM
NET=aiswatch                                      # tên mạng ảo libvirt
V="virsh -c qemu:///system"                       # viết tắt: lệnh virsh nối tới libvirt cấp hệ thống

# Mỗi phần tử mô tả 1 VM, cách nhau bằng dấu cách:
#   tên      IP          vCPU  RAM(MB)  đĩa tối đa
NODES=(
  "cp-1     10.10.0.10  2     3072     25G"
  "worker-1 10.10.0.11  6     11264    50G"
  "worker-2 10.10.0.12  4     8192     50G"
)

# ---------------------------------------------------------------------------
# 2. Kiểm tra điều kiện trước khi làm
# ---------------------------------------------------------------------------
# Chưa có khoá SSH thì dừng (tạo bằng: ssh-keygen -t ed25519)
if [ ! -f "$PUB" ]; then
  echo "Không thấy $PUB"
  exit 1
fi

# Lấy số GB còn trống ở ổ "/":
#   df -BG --output=avail /  -> in cột "Avail" theo đơn vị G (2 dòng: tiêu đề + số)
#   tail -1                  -> chỉ lấy dòng cuối (dòng có số)
#   tr -dc 0-9               -> xoá mọi ký tự không phải chữ số, ví dụ "120G" -> "120"
FREE=$(df -BG --output=avail / | tail -1 | tr -dc 0-9)

# Cần ít nhất 55 GB trống (-lt: nhỏ hơn, tức "less than")
if [ "$FREE" -lt 55 ]; then
  echo "Đĩa chỉ còn ${FREE}G, cần ít nhất 55G"
  exit 1
fi

# ---------------------------------------------------------------------------
# 3. Tạo mạng ảo "aiswatch" 10.10.0.0/24 (nếu chưa có)
# ---------------------------------------------------------------------------
# "net-info" lỗi nghĩa là mạng chưa tồn tại; >/dev/null 2>&1 giấu mọi output
if ! $V net-info "$NET" >/dev/null 2>&1; then
  XML=$(mktemp)                 # tạo file tạm, lưu đường dẫn vào biến XML
  # Ghi nội dung từ dòng sau tới dòng "EOF" vào file tạm.
  # <<EOF (không có nháy) nên $NET vẫn được thay bằng giá trị thật.
  cat > "$XML" <<EOF
<network>
  <name>$NET</name>
  <forward mode='nat'/>
  <bridge name='virbr10' stp='on' delay='0'/>
  <ip address='10.10.0.1' netmask='255.255.255.0'/>
</network>
EOF
  $V net-define "$XML"          # đăng ký mạng với libvirt từ file XML
  rm -f "$XML"                  # xoá file tạm
fi

# Nếu mạng chưa chạy (không có dòng "Active: yes") thì bật nó lên
if ! $V net-info "$NET" | grep -q 'Active:.*yes'; then
  $V net-start "$NET"
fi

# Tự bật mạng mỗi khi laptop khởi động
$V net-autostart "$NET"

# ---------------------------------------------------------------------------
# 4. Tải image gốc Ubuntu (chỉ tải 1 lần)
# ---------------------------------------------------------------------------
# Tạo thư mục chứa đĩa VM, quyền 755 (chủ ghi được, người khác chỉ đọc)
sudo install -d -m 755 "$IMG_DIR"

if [ ! -f "$IMG_DIR/$BASE" ]; then
  TMP=$(mktemp -d)                                    # thư mục tạm để tải về
  curl -fL "$URL/$BASE" -o "$TMP/$BASE"               # tải image (~600 MB); -L đi theo chuyển hướng
  curl -fsSL "$URL/SHA256SUMS" -o "$TMP/SHA256SUMS"   # tải file mã băm để kiểm tra

  # Kiểm tra file tải về không bị hỏng:
  #   grep lấy đúng dòng mã băm của file $BASE trong SHA256SUMS
  #   sha256sum -c - đọc dòng đó và so với file thật; sai thì báo lỗi và script dừng
  # Dấu ( ) chạy trong shell con, nên "cd" không ảnh hưởng phần sau của script.
  (
    cd "$TMP"
    grep " \*\?$BASE\$" SHA256SUMS | sha256sum -c -
  )

  sudo install -m 644 "$TMP/$BASE" "$IMG_DIR/$BASE"   # chép image vào thư mục chung
  rm -rf "$TMP"                                       # xoá thư mục tạm
fi

# ---------------------------------------------------------------------------
# 5. Tạo từng VM
# ---------------------------------------------------------------------------
KEY=$(cat "$PUB")    # nội dung khoá công khai, sẽ ghi vào cấu hình cloud-init

for row in "${NODES[@]}"; do
  # Tách 1 dòng trong NODES thành 5 biến theo dấu cách
  read -r NAME IP CPU RAM SIZE <<< "$row"

  # VM đã tồn tại thì bỏ qua, sang VM tiếp theo
  if $V dominfo "$NAME" >/dev/null 2>&1; then
    echo "$NAME đã có, bỏ qua"
    continue
  fi

  W=$(mktemp -d)     # thư mục tạm chứa file cloud-init của VM này

  # user-data: cloud-init đọc file này ở lần khởi động đầu để
  #   đặt hostname, tạo user "ubuntu" có sudo, chép khoá SSH, ghi /etc/hosts
  cat > "$W/user-data" <<EOF
#cloud-config
hostname: $NAME
manage_etc_hosts: false
users:
  - name: ubuntu
    groups: [sudo]
    shell: /bin/bash
    sudo: ALL=(ALL) NOPASSWD:ALL
    ssh_authorized_keys:
      - $KEY
ssh_pwauth: false
runcmd:
  - printf '127.0.1.1 $NAME\n10.10.0.10 cp-1\n10.10.0.11 worker-1\n10.10.0.12 worker-2\n' >> /etc/hosts
EOF

  # network-config: đặt IP tĩnh cho card mạng có tên bắt đầu bằng "en",
  #   cổng ra Internet (gateway) và DNS đều là 10.10.0.1 (chính laptop)
  cat > "$W/network-config" <<EOF
version: 2
ethernets:
  nic0:
    match:
      name: "en*"
    dhcp4: false
    addresses: [$IP/24]
    routes:
      - to: default
        via: 10.10.0.1
    nameservers:
      addresses: [10.10.0.1]
EOF

  # Đóng gói 2 file trên thành một đĩa CD ảo (seed.iso) để VM đọc khi khởi động
  cloud-localds --network-config="$W/network-config" "$W/seed.iso" "$W/user-data"
  sudo install -m 644 "$W/seed.iso" "$IMG_DIR/$NAME-seed.iso"
  rm -rf "$W"

  # Tạo đĩa của VM dạng qcow2 "chồng lên" image gốc (-b):
  #   chỉ lưu phần khác biệt nên ban đầu rất nhỏ, tối đa $SIZE
  sudo qemu-img create -q -f qcow2 -F qcow2 \
    -b "$IMG_DIR/$BASE" \
    "$IMG_DIR/$NAME.qcow2" "$SIZE"

  # Tạo và bật VM:
  #   --vcpus / --memory        : số CPU và RAM (MB)
  #   --cpu host-passthrough    : VM dùng đúng loại CPU của laptop (nhanh hơn)
  #   --import                  : khởi động thẳng từ đĩa có sẵn, không cài OS
  #   --graphics none           : không có màn hình, chỉ dùng SSH
  #   --noautoconsole           : không mở console, lệnh trả về ngay
  #   --disk ...qcow2           : đĩa chính; discard=unmap trả lại dung lượng khi xoá file trong VM
  #   --disk ...seed.iso        : đĩa CD chứa cấu hình cloud-init
  #   --network network=$NET    : cắm VM vào mạng ảo aiswatch
  virt-install --connect qemu:///system \
    --name "$NAME" \
    --vcpus "$CPU" \
    --memory "$RAM" \
    --cpu host-passthrough \
    --osinfo detect=on,require=off \
    --import \
    --graphics none \
    --noautoconsole \
    --disk "path=$IMG_DIR/$NAME.qcow2,format=qcow2,bus=virtio,discard=unmap" \
    --disk "path=$IMG_DIR/$NAME-seed.iso,device=cdrom" \
    --network "network=$NET,model=virtio"
done

# In danh sách VM để kiểm tra
$V list --all

#!/usr/bin/env bash
# Chuẩn bị một node để chạy Kubernetes: tắt swap, bật module mạng,
# cài containerd, kubelet, kubeadm, kubectl.
# Chạy bằng sudo trên MỌI node:  sudo bash prepare-node.sh

# Dừng ngay khi có lỗi (-e), khi dùng biến chưa gán (-u), hoặc khi một vế của "a | b" lỗi
set -euo pipefail

K8S_MINOR=v1.37              # phiên bản Kubernetes cần cài
REGISTRY=10.10.0.10:30500    # registry nội bộ chứa image aiswatch (dựng ở bước 7)

# ---------------------------------------------------------------------------
# 1. Tắt swap: kubelet mặc định từ chối chạy khi swap đang bật
# ---------------------------------------------------------------------------
swapoff -a                                  # tắt swap ngay bây giờ
# Thêm dấu "#" vào đầu dòng swap trong /etc/fstab để sau khi khởi động lại swap vẫn tắt.
# -i.bak: sửa thẳng file và giữ bản sao lưu /etc/fstab.bak
sed -i.bak '/\sswap\s/s/^/#/' /etc/fstab

# ---------------------------------------------------------------------------
# 2. Nạp 2 module kernel mà mạng của container cần
# ---------------------------------------------------------------------------
# Ghi tên module vào file này để chúng tự nạp mỗi lần khởi động
cat > /etc/modules-load.d/k8s.conf <<EOF
overlay
br_netfilter
EOF
modprobe overlay          # overlay: hệ thống file nhiều lớp của image container
modprobe br_netfilter     # br_netfilter: cho iptables nhìn thấy gói tin đi qua bridge

# ---------------------------------------------------------------------------
# 3. Bật chuyển tiếp gói tin (để pod trên các node nói chuyện được với nhau)
# ---------------------------------------------------------------------------
cat > /etc/sysctl.d/99-kubernetes.conf <<EOF
net.bridge.bridge-nf-call-iptables  = 1
net.bridge.bridge-nf-call-ip6tables = 1
net.ipv4.ip_forward                 = 1
EOF
sysctl --system >/dev/null   # áp dụng ngay mọi file trong /etc/sysctl.d/

# ---------------------------------------------------------------------------
# 4. Cài containerd: phần mềm thật sự chạy container trên node
# ---------------------------------------------------------------------------
apt-get update
apt-get install -y containerd apt-transport-https ca-certificates curl gpg

mkdir -p /etc/containerd
# Sinh file cấu hình mặc định
containerd config default > /etc/containerd/config.toml
# Dùng systemd quản lý cgroup, cho khớp với kubelet
sed -i 's/SystemdCgroup = false/SystemdCgroup = true/' /etc/containerd/config.toml
# Chỉ cho containerd đọc cấu hình registry trong thư mục certs.d
sed -i "s|config_path = .*|config_path = '/etc/containerd/certs.d'|" /etc/containerd/config.toml

# Cho phép kéo image từ registry nội bộ bằng HTTP thường (registry này không có HTTPS)
mkdir -p "/etc/containerd/certs.d/$REGISTRY"
cat > "/etc/containerd/certs.d/$REGISTRY/hosts.toml" <<EOF
server = "http://$REGISTRY"
[host."http://$REGISTRY"]
  capabilities = ["pull", "resolve"]
EOF

systemctl restart containerd   # khởi động lại để nhận cấu hình mới
systemctl enable containerd    # tự chạy khi node khởi động

# ---------------------------------------------------------------------------
# 5. Cài kubelet, kubeadm, kubectl từ kho apt chính thức của Kubernetes
# ---------------------------------------------------------------------------
mkdir -p -m 755 /etc/apt/keyrings

# Tải khoá ký của kho apt, chuyển sang dạng nhị phân (--dearmor) và lưu lại.
# apt dùng khoá này để kiểm tra gói tải về đúng là của Kubernetes.
curl -fsSL "https://pkgs.k8s.io/core:/stable:/$K8S_MINOR/deb/Release.key" \
  | gpg --dearmor --yes -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg

# Thêm kho apt của Kubernetes v1.37
echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/$K8S_MINOR/deb/ /" \
  > /etc/apt/sources.list.d/kubernetes.list

apt-get update
apt-get install -y kubelet kubeadm kubectl   # kubelet: agent trên node; kubeadm: dựng cụm; kubectl: lệnh điều khiển
apt-mark hold kubelet kubeadm kubectl        # khoá phiên bản, "apt upgrade" sẽ không tự nâng cấp
systemctl enable kubelet                     # tự chạy kubelet khi node khởi động

echo "Node đã sẵn sàng: $(hostname)"

#!/usr/bin/env bash
#
# One-shot host prep for deploying RVCrypt on an Oracle Cloud "Always Free"
# Ubuntu 22.04 (ARM) VM. Idempotent — safe to re-run.
#
# It installs Docker, opens the OS firewall for 80/443 (the layer Oracle's
# Ubuntu images block by default), tunes the kernel for thousands of concurrent
# connections, and adds a swap safety net.
#
# It does NOT open the OCI cloud firewall (Security List / NSG) — do that in the
# console: add ingress TCP 80 and 443 from 0.0.0.0/0.
#
# Usage:
#   scp -i key.pem -r RV13 ubuntu@IP:~/rvcrypt
#   ssh -i key.pem ubuntu@IP
#   cd ~/rvcrypt && sudo bash deploy/oracle/setup.sh
#   # then (after editing Caddyfile with your domain):
#   docker compose up -d --build

set -euo pipefail

if [[ $EUID -ne 0 ]]; then
  echo "Run with sudo: sudo bash $0" >&2
  exit 1
fi

TARGET_USER="${SUDO_USER:-ubuntu}"

echo "==> [1/5] Installing Docker + Compose"
apt-get update -y
apt-get install -y docker.io docker-compose-v2
systemctl enable --now docker
usermod -aG docker "$TARGET_USER" || true

echo "==> [2/5] Opening OS firewall for 80/443 (iptables)"
# Insert ACCEPT rules ahead of the default REJECT that Oracle's image ships with.
for port in 80 443; do
  if ! iptables -C INPUT -m state --state NEW -p tcp --dport "$port" -j ACCEPT 2>/dev/null; then
    iptables -I INPUT 6 -m state --state NEW -p tcp --dport "$port" -j ACCEPT
  fi
done
apt-get install -y iptables-persistent >/dev/null 2>&1 || true
netfilter-persistent save || true

echo "==> [3/5] Kernel tuning for high concurrency"
cat >/etc/sysctl.d/99-rvcrypt.conf <<'EOF'
net.core.somaxconn = 65535
net.ipv4.tcp_max_syn_backlog = 65535
net.ipv4.ip_local_port_range = 1024 65535
EOF
sysctl --system >/dev/null

echo "==> [4/5] Raising file-descriptor limits"
cat >/etc/security/limits.d/99-rvcrypt.conf <<'EOF'
* soft nofile 1048576
* hard nofile 1048576
EOF

echo "==> [5/5] Adding 4G swap (if not present)"
if ! swapon --show | grep -q '/swapfile'; then
  fallocate -l 4G /swapfile
  chmod 600 /swapfile
  mkswap /swapfile
  swapon /swapfile
  grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' >>/etc/fstab
fi

echo
echo "Done. Next:"
echo "  1. Log out and back in so the 'docker' group applies to $TARGET_USER."
echo "  2. Add ingress TCP 80 + 443 in the OCI console (Security List / NSG)."
echo "  3. Point your domain's A record at this VM's public IP."
echo "  4. Edit Caddyfile (set your domain), then: docker compose up -d --build"

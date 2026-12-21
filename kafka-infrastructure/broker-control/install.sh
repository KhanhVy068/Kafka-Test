#!/usr/bin/env bash
# Run manually as root on the Kafka VM only. Arguments: project, cluster ID, source IP, public key.
set -euo pipefail
[[ $EUID == 0 && $# == 4 ]] || { echo "Cần quyền root, project, Cluster ID, IP Application và đường dẫn .pub"; exit 1; }
cd "$(dirname "${BASH_SOURCE[0]}")"
[[ $1 =~ ^nt132-cluster-(azure|distributed)$ && $2 =~ ^[a-zA-Z0-9_-]{22}$ && $4 == /*.pub ]]
python3 - "$3" <<'PY'
import ipaddress,sys
ip=ipaddress.IPv4Address(sys.argv[1])
if not any(ip in ipaddress.ip_network(net) for net in ("10.0.0.0/8","172.16.0.0/12","192.168.0.0/16")):
    sys.exit("Cần IPv4 nội bộ")
PY
ssh-keygen -lf "$4" >/dev/null
read -r kind key _ < "$4"
[[ $kind == ssh-ed25519 && $key =~ ^[a-zA-Z0-9+/=]+$ ]]
if id nt132-control >/dev/null 2>&1 || [[ -e /etc/nt132-control ]]; then
  echo "Tài khoản hoặc cấu hình đã tồn tại. Không ghi đè."
  exit 1
fi
command -v visudo >/dev/null
useradd --system --user-group --home-dir /var/lib/nt132-ssh --shell /bin/sh nt132-control
install -d -o root -g root -m 755 /var/lib/nt132-ssh /var/lib/nt132-ssh/.ssh
install -d -o root -g root -m 700 /var/lib/nt132-control
install -m 755 -o root -g root agent.py /usr/local/sbin/nt132-control
printf '%s %s\n' "$1" "$2" > /etc/nt132-control
printf '%s\n' 'nt132-control ALL=(root) NOPASSWD: /usr/local/sbin/nt132-control ""' >/etc/sudoers.d/nt132-control
chmod 440 /etc/sudoers.d/nt132-control
visudo -cf /etc/sudoers.d/nt132-control
cat >/etc/systemd/system/nt132-recover.service <<'UNIT'
[Unit]
Description=UC03 ownership recovery
After=docker.service
[Service]
Type=oneshot
ExecStart=/usr/local/sbin/nt132-control --watch
TimeoutStartSec=180
UNIT
cat >/etc/systemd/system/nt132-recover.timer <<'UNIT'
[Unit]
Description=UC03 independent watchdog
[Timer]
OnBootSec=20
OnUnitActiveSec=15
AccuracySec=2
[Install]
WantedBy=timers.target
UNIT
systemctl daemon-reload
systemctl enable --now nt132-recover.timer
printf 'from="%s",restrict,command="/usr/bin/sudo -n /usr/local/sbin/nt132-control" %s %s\n' "$3" "$kind" "$key" >/var/lib/nt132-ssh/.ssh/authorized_keys
chmod 644 /var/lib/nt132-ssh/.ssh/authorized_keys
echo "Đã cài Broker Control và bộ hẹn giờ khôi phục."

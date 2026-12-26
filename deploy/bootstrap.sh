#!/bin/bash
# EC2 user data: runs once on first boot. Swap (the box has 2 GB RAM), Docker, the code.
set -euxo pipefail
if [ ! -f /swapfile ]; then
  fallocate -l 2G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
  echo '/swapfile none swap sw 0 0' >> /etc/fstab
  sysctl -w vm.swappiness=10 && echo 'vm.swappiness=10' >> /etc/sysctl.conf
fi
curl -fsSL https://get.docker.com | sh
usermod -aG docker ubuntu
apt-get install -y git
[ -d /home/ubuntu/app ] || sudo -u ubuntu git clone https://github.com/OmPrakashSingh1704/blinkut-flash-sale.git /home/ubuntu/app
touch /home/ubuntu/.bootstrap-done

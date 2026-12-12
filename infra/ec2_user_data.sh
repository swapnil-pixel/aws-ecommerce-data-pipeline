#!/bin/bash
# EC2 user data for Amazon Linux 2023: installs Docker, Docker Compose and git.
# Paste this into "Advanced details -> User data" when launching the instance.
# It runs once, as root, on first boot. Log: /var/log/cloud-init-output.log
set -euxo pipefail

dnf update -y
dnf install -y docker git
systemctl enable --now docker
usermod -aG docker ec2-user

# Docker Compose v2 plugin (not in the Amazon Linux repos)
mkdir -p /usr/local/lib/docker/cli-plugins
curl -sSL "https://github.com/docker/compose/releases/latest/download/docker-compose-linux-$(uname -m)" \
  -o /usr/local/lib/docker/cli-plugins/docker-compose
chmod +x /usr/local/lib/docker/cli-plugins/docker-compose

docker --version
docker compose version
echo "USER DATA FINISHED"

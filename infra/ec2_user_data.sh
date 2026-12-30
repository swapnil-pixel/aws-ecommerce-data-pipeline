#!/bin/bash
# EC2 user data for Amazon Linux 2023: bootstraps the Airflow server.
# Paste into "Advanced details -> User data" when launching the instance,
# after setting BUCKET below (v2: the landing bucket, terraform output landing_bucket;
# ALERTS_TOPIC_ARN is optional). It runs once, as root, on first boot.
# Log: /var/log/cloud-init-output.log   (look for "BOOTSTRAP FINISHED")
#
# What it does:
#   1. installs Docker and the Docker Compose plugin
#   2. copies the Airflow folder that CI/CD deployed to s3://BUCKET/scripts/airflow/
#   3. writes /home/ec2-user/airflow/.env with a random admin password
#   4. starts Airflow (docker compose up -d)
# AWS access comes from the instance role ecom-airflow-ec2-role; no keys.
set -euxo pipefail

BUCKET="YOUR_BUCKET_NAME"
REGION="ap-southeast-2"
ALERTS_TOPIC_ARN=""            # optional (v2): terraform output alerts_topic_arn
AIRFLOW_HOME_DIR=/home/ec2-user/airflow

# 1. Docker + Compose
dnf update -y
dnf install -y docker
systemctl enable --now docker
usermod -aG docker ec2-user
mkdir -p /usr/local/lib/docker/cli-plugins
curl -sSL "https://github.com/docker/compose/releases/latest/download/docker-compose-linux-$(uname -m)" \
  -o /usr/local/lib/docker/cli-plugins/docker-compose
chmod +x /usr/local/lib/docker/cli-plugins/docker-compose

# 2. Airflow files deployed by GitHub Actions
mkdir -p "$AIRFLOW_HOME_DIR"
aws s3 sync "s3://${BUCKET}/scripts/airflow/" "$AIRFLOW_HOME_DIR/" --region "$REGION"
mkdir -p "$AIRFLOW_HOME_DIR/dags" "$AIRFLOW_HOME_DIR/logs"

# 3. Settings (never committed to Git)
ADMIN_PASSWORD="$(openssl rand -base64 18 | tr -dc 'A-Za-z0-9' | head -c 16)"
FERNET_KEY="$(python3 -c 'import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())')"
cat > "$AIRFLOW_HOME_DIR/.env" <<EOF
ECOM_BUCKET=${BUCKET}
AWS_REGION=${REGION}
AIRFLOW_UID=1000
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=${ADMIN_PASSWORD}
FERNET_KEY=${FERNET_KEY}
ALERTS_TOPIC_ARN=${ALERTS_TOPIC_ARN}
EOF
chown -R ec2-user:ec2-user "$AIRFLOW_HOME_DIR"
chmod 600 "$AIRFLOW_HOME_DIR/.env"

# 4. Start Airflow (first start takes 5-8 minutes: image pull, Databricks provider install, database setup)
cd "$AIRFLOW_HOME_DIR"
docker compose up -d

docker compose ps
echo "BOOTSTRAP FINISHED"

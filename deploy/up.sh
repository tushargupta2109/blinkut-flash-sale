#!/bin/sh
# Builds and starts everything on this machine. Safe to run again after an update.
set -eu
cd "$(dirname "$0")"

if [ ! -f .env ]; then
	umask 077
	sed -E "s/^(POSTGRES_PASSWORD|INTERNAL_TOKEN|AUTH_SECRET|GRAFANA_ADMIN_PASSWORD)=$/\1=@/" .env.example |
		while IFS= read -r line; do
			case "$line" in
			*=@) echo "${line%@}$(openssl rand -hex 32)" ;;
			*) echo "$line" ;;
			esac
		done >.env
	echo "Made deploy/.env with new secrets. Set SITE_ADDRESS in it for HTTPS."
fi
docker compose build
docker compose up -d --remove-orphans
docker compose ps

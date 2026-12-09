#!/usr/bin/env bash
# Prepares one machine of the real-network runs (docs/benchmarks.md, "Real
# network"), as root on a fresh Ubuntu 24.04 Droplet.
#
# usage: provision.sh db|broker|client <db-ip> <broker-ip> <client-ip>
#
# The addresses are the machines' private ones. On db it installs PostgreSQL 17
# from the PostgreSQL project's apt repository, keeps the packaged
# configuration, listens on the private address as well as on localhost, and
# lets the postgres role in from the other two machines only. On broker it
# installs the PostgreSQL 17 binaries without a cluster, for pgbench. On every
# machine it stops the timers that would start apt in the middle of a run.
set -euo pipefail

[ "$#" -eq 4 ] || { echo "usage: provision.sh db|broker|client <db-ip> <broker-ip> <client-ip>" >&2; exit 2; }
role=$1 db_ip=$2 broker_ip=$3 client_ip=$4
export DEBIAN_FRONTEND=noninteractive

systemctl stop unattended-upgrades.service apt-daily.timer apt-daily-upgrade.timer apt-daily.service apt-daily-upgrade.service || true
# A first boot may still hold the dpkg lock.
while fuser /var/lib/dpkg/lock-frontend >/dev/null 2>&1; do sleep 2; done

pgdg() {
  apt-get -qq update
  apt-get -qq install -y postgresql-common curl >/dev/null
  /usr/share/postgresql-common/pgdg/apt.postgresql.org.sh -y >/dev/null
}

case "$role" in
db)
  pgdg
  apt-get -qq install -y postgresql-17 >/dev/null
  conf=/etc/postgresql/17/main
  echo "listen_addresses = 'localhost,$db_ip'" >"$conf/conf.d/listen.conf"
  printf 'host all postgres %s/32 trust\nhost all postgres %s/32 trust\n' "$broker_ip" "$client_ip" >>"$conf/pg_hba.conf"
  systemctl restart postgresql@17-main
  ;;
broker)
  # pgbench ships in the server package; no cluster is created, so no server
  # runs here.
  mkdir -p /etc/postgresql-common
  echo 'create_main_cluster = false' >/etc/postgresql-common/createcluster.conf
  pgdg
  apt-get -qq install -y postgresql-17 >/dev/null
  ;;
client)
  ;;
*)
  echo "provision.sh: unknown role $role" >&2
  exit 2
  ;;
esac
echo "provisioned $role"

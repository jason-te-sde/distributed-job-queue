# Readings taken by hand

The steps of the run that `run.sh` did not do, with what each returned. Times are UTC on 2026-12-20. The database's private host name is left out; it names the cloud account.

## Before the run

- 04:27:39: the first runner, `djq-doks2-runner` (Droplet 631895110, `c-2`, `sfo2`), was created for the tests of the suite's change and `scripts/preflight.sh`. The preflight passed at `2a08453`, and the draft pull request's CI passed. The runner was deleted at about 05:28.
- 09:25:29: the second runner, Droplet 631951946 (`c-2`, `sfo2`, VPC `244adfbb-1802-455d-8909-bcb64b7b74a6`, private address 10.120.0.2), was created. It was provisioned with Go 1.27.5, Docker 29.1.3, kubectl 1.37.1, Helm 4.1.3 and the PostgreSQL 16 client, each download checked against its published checksum. The repository was copied to it at `2a08453`, with no change in the tree.
- 10:00:05: the account's Droplet list held only that runner.
- 10:00: `doks-list-options` offered `1.37.2-do.3`, `1.36.6-do.3` and `1.35.10-do.3`. The run used `1.37.2-do.3`.

## The cluster and the database

- 10:00:24: cluster `djq-doks2` (`1a7e4406-0f69-4cc5-9519-11f8339fbc1f`) created: `1.37.2-do.3`, not highly available, node pool `djq-pool` of two `c-4`, in VPC `244adfbb-1802-455d-8909-bcb64b7b74a6`, tag `credits-2026-12`.
- 10:00:30: database `djq-doks2-pg` (`81a13443-5c21-4e92-87ba-a814f1569846`) created: PostgreSQL 18, `db-s-4vcpu-8gb`, one node, in the same VPC, tag `credits-2026-12`.
- About 10:06: the database was online, and both nodes (Droplets 631959301 and 631959302) were running.
- 10:06:50: `doks-get-credentials` issued the kubeconfig's token, valid until 2026-12-27 10:06:50. The kubeconfig was written on the runner only.
- About 10:07:05: `kubectl get nodes` from the runner showed `djq-pool-3lq197` (10.120.0.5) and `djq-pool-3lq19m` (10.120.0.6) Ready, 65 s and 59 s old.
- Right after that: the database's trusted sources were set to the cluster (type `k8s`) and the runner (type `droplet`, 631951946).
- 10:07:20: from the runner, `psql` reached the database's private host over the VPC (10.120.0.3): `PostgreSQL 18.7 on x86_64-pc-linux-gnu`, `max_connections` 200.
- 10:07:27: `kube-system/konnectivity-agent` (a Deployment, 2 of 2) had rolled out.
- 10:07:49: a one-off `postgres:18` pod on `djq-pool-3lq19m` ran `pg_isready` against the database's private host: `accepting connections`, exit status 0.
- 10:07:56 to 10:08:50: `run.sh env keda image`, exit status 0 (`setup.log`).
- 10:09:00 to 10:54:03: `run.sh e2e-1 e2e-2 e2e-3 explain`, exit status 0 (`runs.log`). The files were copied off the runner at 10:54:20.

## Deletion

- 10:54:47: the cluster, the database and the runner were deleted. Each call reported success.
- 10:55:50: the two node Droplets were still listed; the Kubernetes and database lists were empty.
- 10:56:01: the kubeconfig's token was revoked (`POST https://cloud.digitalocean.com/v1/oauth/revoke`, HTTP 200). At 10:56:26 the API answered it with HTTP 401, with the same body as for a made-up token.
- About 10:57:30: the Droplet list was empty.
- 10:57:46: the volume, load balancer, registry, Kubernetes, database and Droplet lists were all empty.

## Prices and cost

- Prices: `c-2` $0.0625 and `c-4` $0.125 an hour (the API's size list). The database, 4 vCPUs and 8 GiB: $0.18170 an hour and $122.10 a month on https://www.digitalocean.com/pricing/managed-databases, read at about 11:15.
- At list price:
  - the runners, 60 + 89 = 149 minutes × $0.0625 / 60 = $0.155;
  - the nodes, 2 × 57 minutes (10:00:24 to about 10:57:30) × $0.125 / 60 = $0.2375;
  - the database, 54 minutes (10:00:30 to 10:54:47) × $0.1817 / 60 = $0.164;
  - in all, $0.556.
- Billed by the whole hour: 0.0625 + 0.125 + 2 × 0.125 + 0.1817 = $0.619.

---
title: Deployment
---

# Deployment

## Docker images

Docker images and the compose example are covered on the [Install](./install.md) page.

## High availability

Karapace uses a leader/replica architecture for high availability and load balancing.
Instances coordinate through a Kafka consumer group (`group_id`) and elect a master that
handles writes; the others serve reads and forward writes.

Relevant configuration:

- `advertised_hostname`, `advertised_port`, `advertised_protocol` — how an instance is
  reached by its peers. All nodes must set these so they can reach each other.
- `master_eligibility` — set to `false` to keep an instance from being promoted to master
  (for example, a standby in another location).
- `master_election_strategy` — how the master is chosen.
- `waiting_time_before_acting_as_master_ms` — how long a newly elected master waits before
  acting.

## Startup

Each instance keeps the schemas in memory and rebuilds them at startup by reading the
schemas topic from the beginning. On a large topic this takes seconds. Until it has read
the topic to the end once, the instance answers Schema Registry requests with HTTP `503`,
error code `50301` and a `Retry-After` header, instead of answering from incomplete data.
Clients should retry these responses. Later rebalances and master changes do not bring the
`503` back.

`/`, `/_health`, `/metrics` and `/master_available` are served during startup.
`/_health` reports progress in `schema_registry_initial_load_completed`.

`/_health` returns `200` during startup, so it is a liveness check only. Do not use it as the
readiness check of a load balancer or a Kubernetes `httpGet` readiness probe, because that probe
would mark the instance ready before its schemas are loaded. Probe `GET /schemas/types` instead.
It returns `503` until the initial load completes and does not read the stored schemas. If OIDC
authentication is enabled, the probe must send a token, or `/schemas/types` must be listed in
`sasl_oauthbearer_skip_auth_paths`.

## Running as a service

Once installed, the `karapace` program is on your path. It is the main daemon process and
should be run under a service manager such as `systemd`. Set `log_handler` to `systemd`
when running that way.

## Uninstall

Docker:

```bash
docker ps | grep karapace
docker stop <CONTAINER_ID>
docker rm <CONTAINER_ID>
```

Source install:

```bash
pip uninstall karapace
```

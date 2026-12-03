---
title: Troubleshooting
---

# Troubleshooting

## Source install fails to build

- Make sure you have an up-to-date version of [wheel](https://pypi.org/project/wheel/).
- Updated versions of `go` and `rust` are required to build Karapace from source.
- Create and activate a virtual environment (venv) to manage dependencies.

## Service will not start

- At least one of `karapace_registry` and `karapace_rest` must be enabled, otherwise the
  service refuses to start.
- Make sure Kafka is running and reachable at `bootstrap_uri` before starting Karapace.
- The `runtime` directory (see `protobuf_runtime_directory`) **must** exist — Karapace
  fails if it does not.

## Protobuf produce or consume fails on the REST proxy

- The REST proxy runs Protobuf serialization and deserialization in child processes,
  started by a Python `forkserver`. It listens on a Unix socket in Python's temporary
  directory, so the process needs a writable one: `TMPDIR`, `/tmp`, `/var/tmp` or
  `/usr/tmp`. Without it, every Protobuf request fails with
  `FileNotFoundError: No usable temporary directory found`, and the REST proxy logs
  `Warming up the protobuf serialization processes failed` at startup.
- With a read-only root file system, for example `ProtectSystem=strict` in a `systemd`
  unit, give the service a private writable `/tmp` (`PrivateTmp=yes`) or point `TMPDIR`
  to a writable directory.

## Empty or unexpected subject list

`GET /subjects` returns an empty array when no schemas are registered yet. If you expect
data, confirm that the reader is consuming the correct `topic_name` (`_schemas` by
default) and that the instance has access to that topic.

## OAuth2 startup failures

- `sasl_oauthbearer_jwks_endpoint_url` must use `https://`; startup fails on a plain-HTTP
  URL unless `sasl_oauthbearer_allow_insecure_jwks` is set (dev/test only).
- Enabling `sasl_oauthbearer_authorization_enabled` requires
  `sasl_oauthbearer_roles_claim_path` to be set, or startup fails.
- `sasl_oauthbearer_authorization_source: acl` requires
  `sasl_oauthbearer_authorization_enabled: true`, `registry_authfile` and a non-empty
  `sasl_oauthbearer_sub_claim_name`, or startup fails.

## 401 / 403 responses with OAuth2

- A `401` with `{"error": "Unauthorized", ...}` means the token was missing or invalid
  (bad signature, issuer, audience, or expired).
- A `403` means the token is valid but lacks the role required for the request method.
  Check `sasl_oauthbearer_method_roles` and `sasl_oauthbearer_roles_claim_path`.
- With `sasl_oauthbearer_authorization_source: acl`, a valid token whose identity has no
  matching permission in `registry_authfile` gets:
  - `404` (`40401`, subject not found) on a request for a specific subject, such as
    `/subjects/{subject}/...`, `/config/{subject}` or `/mode/{subject}`. The response is the
    same as for a missing subject, so callers cannot probe which subjects exist.
  - `403` on global `/config` and `/mode`.
  - Only the permitted subjects in list responses such as `GET /subjects`.

  If the Schema Registry log shows `principal '<value>' has no authfile permissions`, add a
  `permissions` entry for that exact value, or change `sasl_oauthbearer_sub_claim_name`.

## Protobuf compiler version

Karapace requires a Protobuf compiler whose major version is not ahead of the pinned
`protobuf` runtime library. An older `protoc` is fine.

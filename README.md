# Connector Worker Service

This service is the outbound execution runtime for Tenarie connector jobs.

It is designed for customer-hosted operation:

- the worker pulls jobs from Tenarie
- the worker calls approved remote APIs
- the worker pushes results back to Tenarie
- the worker does not require inbound callbacks for job execution

If you want a guided product example first, start with [HOWTO_GUIDE.md](./HOWTO_GUIDE.md).
If you want the deeper operator and validation walkthrough, use [E2E_TEST_GUIDE.md](./E2E_TEST_GUIDE.md).

## License and Security

- License: [LICENSE](./LICENSE)
- Security reporting: [SECURITY.md](./SECURITY.md)

This worker is source-available beta software from Tenarie Limited. It is
provided for Tenarie customers to review, download, and integrate with their
own approved API services while they maintain a valid Tenarie license.

## Repository contents

- `config/`: minimal Django and Celery settings for the worker runtime
- `runtime/`: healthchecks, worker loop commands, and execution services
- `connectors/`: safe outbound connector capability helpers
- `tenarie_client/`: small Tenarie Core API client for claim, heartbeat, config, and result calls
- `observability/`: log and error-detail redaction helpers
- `tests/`: focused regression coverage for the worker runtime

## Current status

The current proven slice is intentionally narrow and security-focused:

- supported capabilities:
  - `custom_api:get_json`
  - `custom_api:linear_steps`
  - `synthetic_async:v1` for controlled durable-operation lifecycle validation
- supported destination families:
  - `assets:create_or_reuse`
  - `risks:create_or_reuse`
  - `tasks:create`
  - `vulnerabilities:create`
  - `control_test_results:append`
- supported execution model:
  - outbound `https://` source calls only
  - worker callback to Tenarie over `https://` in normal operation
  - local worker-owned secret resolution through environment references
  - bounded page, offset, cursor, and same-origin next-link pagination
  - numeric cross-job continuation on the first GET step, including plans with
    later bounded linear request steps
  - per-record child pagination for at most 50 parent records, with explicit
    parent-field projection and a 500-record combined step ceiling

What this worker now does well:

- fails closed when a production secret key is missing
- keeps the health endpoint minimal
- narrows Celery retries to transport failures instead of all exceptions
- validates the Tenarie control-plane base URL as `https://`
- allows a narrow debug-only `http://` exception for local worker-to-core development through loopback or one explicit dev host/IP allowlist
- handles malformed upstream `Content-Length` headers safely
- uses graceful shutdown and bounded retry backoff in the long-running polling commands
- renews the Core-side Connector-job lease every 60 seconds while a provider
  request or execution plan is active
- claims short submit/status/download/normalize jobs for Core-owned durable
  provider operations and returns metadata-only summaries without sleeping
  between provider polls

What is intentionally still deferred:

- external secret backend integration such as Vault
- provider SDK families beyond the current `custom_api` runtime
- production provider adapters for Tenable exports, Snyk Tests, or other
  asynchronous APIs; the synthetic capability is not enabled by default and is
  not a provider support claim

## Beta and responsibility notice

This worker is published for customer inspection and integration, but it
remains beta software. Users are expected to review the code, read the
supporting documentation, validate the worker in their own environment, and
apply any additional hardening their deployment requires.

## Security and operating contract

This worker is built around a simple boundary:

- Tenarie stores workflow configuration and non-secret auth metadata
- the worker resolves real source credentials locally
- outbound source APIs must be `https://`
- the Tenarie control-plane URL must also be `https://`

Local development exception:

- when `DJANGO_DEBUG=True` and `TENARIE_ALLOW_INSECURE_DEV_CORE_TRANSPORT=True`, the worker may talk to Tenarie Core over `http://` only for loopback hosts or one exact host/IP listed in `TENARIE_INSECURE_DEV_CORE_HOSTS`
- it does not relax the worker's outbound source-request `https://` rules

The health surface is intentionally small:

- `GET /health/` returns only a minimal readiness payload
- runtime exceptions are logged server-side, not returned to callers
- if you expose `/health/`, treat it as an infrastructure endpoint rather than a user-facing API

## Environment contract

Required settings:

- `TENARIE_CORE_BASE_URL`
- `TENARIE_WORKER_API_TOKEN`
- `TENARIE_WORKER_ID`
- `TENARIE_WORKER_CAPABILITY_KEYS`

Worker lease setting:

- `TENARIE_WORKER_HEARTBEAT_INTERVAL_SECONDS` defaults to 60 and is bounded to
  10 through 60 seconds. Keep it below Core's Connector-job lease duration.

Recommended Django settings:

- `DJANGO_DEBUG=False` for production
- `DJANGO_SECRET_KEY=<unique persistent secret>` for production

Local development convenience:

- when `DJANGO_DEBUG=True`, the worker will generate an ephemeral `SECRET_KEY` automatically if one is not provided
- when `DJANGO_DEBUG=True` and `TENARIE_ALLOW_INSECURE_DEV_CORE_TRANSPORT=True`, the worker may use a loopback `http://` `TENARIE_CORE_BASE_URL` or one exact host/IP listed in `TENARIE_INSECURE_DEV_CORE_HOSTS` for local development
- when `DJANGO_DEBUG=False`, startup fails if `DJANGO_SECRET_KEY` is missing or still using the placeholder pattern

The example env file is at [`env.example`](./env.example).
Keep your real `.env` local only; this repository includes a service-local [`.gitignore`](./.gitignore) so it is not committed by default.

## Ubuntu 24.04 installer

For a clean Ubuntu 24.04 server or an existing worker installation, run the
guided installer from a clean, reviewed worker checkout:

```bash
sudo python3 install_ubuntu.py
```

The installer verifies Ubuntu 24.04 and Python 3.12+, installs Docker Engine
and the Docker Compose plugin when needed, prompts for the Tenarie Core HTTPS
base URL, worker API key, worker identifier, and capabilities, then starts the
bundled Redis, poller, and executor services.

It renders `.env` with a persistent Django secret and Redis password on a new
installation. On an existing installation, it retains existing Django and
Redis secrets unless you explicitly choose to rotate them, and preserves
connector-specific environment assignments such as provider API tokens. The
file is atomically written with `0600` permissions; neither its values nor the
worker API key are printed by the installer.

The installer does not open firewall ports or test remote provider access. The
server needs outbound HTTPS access to Tenarie Core and to each approved
provider API. It also requires a clean Git checkout so the output can record
the source commit and local worker image ID; the beta image tag is not a
release identity.

After the installer completes, add each connector's local secret to `.env`.
The environment-variable name must exactly match that Connector auth
reference's key, for example:

```env
TENARIE_CONTROL_TESTS_SOURCE_TOKEN=<source-api-token>
```

Then rerun `sudo python3 install_ubuntu.py`, or recreate only the worker
containers:

```bash
sudo docker compose up -d --force-recreate worker-executor worker-poller
```

### Controlled synthetic lifecycle validation

`synthetic_async:v1` is excluded from the example worker's active capability
list. For a bounded P5 validation exercise only, append it explicitly:

```env
TENARIE_WORKER_CAPABILITY_KEYS=custom_api:get_json,custom_api:linear_steps,synthetic_async:v1
```

Core must independently enable `WORKFLOW_SYNTHETIC_ASYNC_VALIDATION_ENABLED`
and an operator must launch a run with the guarded
`start_synthetic_provider_operation` management command. The synthetic adapter
does not call the selected Workflow's provider or destination actions and does
not represent support for a provider integration. Remove the capability and
disable the Core setting when the validation exercise is complete.

## Local setup

From the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r services/connector_worker/requirements.txt
cd services/connector_worker
cp env.example .env
```

Then set at least:

```env
DJANGO_SECRET_KEY=replace-with-a-unique-secret-key
DJANGO_DEBUG=False

TENARIE_CORE_BASE_URL=https://your-tenant.tenarie.com
TENARIE_WORKER_API_TOKEN=<worker-api-token>
TENARIE_WORKER_ID=connector-worker-1
TENARIE_WORKER_CAPABILITY_KEYS=custom_api:get_json,custom_api:linear_steps
REDIS_PASSWORD=<redis-password>
```

Docker-based local development example:

```env
DJANGO_DEBUG=True
TENARIE_ALLOW_INSECURE_DEV_CORE_TRANSPORT=True
TENARIE_INSECURE_DEV_CORE_HOSTS=192.168.1.25
TENARIE_CORE_BASE_URL=http://192.168.1.25:8000
```

If you point the worker at a local tenant domain such as
`http://your-tenant.tenarie.local:8000`, also set a Docker host alias so the
container resolves that hostname back to the machine running Django:

```env
TENARIE_DOCKER_CORE_HOST_ALIAS=your-tenant.tenarie.local
```

The bundled compose stack maps `TENARIE_DOCKER_CORE_HOST_ALIAS` to Docker's
`host-gateway`. Keep this alias equal to the hostname portion of
`TENARIE_CORE_BASE_URL` when you use a local `.tenarie.local` tenant domain.

If your connector auth reference uses a worker-local environment secret, add that too. Example:

```env
TENARIE_CONTROL_TESTS_SOURCE_TOKEN=<source-api-token>
```

Run validation:

```bash
cd services/connector_worker
python manage.py check
python -m unittest discover tests
```

Focused entry points:

- `python -m unittest tests.test_worker_settings`
- `python -m unittest tests.test_tenarie_client`
- `python -m unittest tests.test_custom_api`

## Docker and compose

The bundled customer-hosted stack lives in [compose.yaml](./compose.yaml).

The example stack runs the worker and Redis without Linux capabilities, with a
read-only root filesystem, bounded temporary filesystems, process/CPU/memory
ceilings, executor concurrency of two, and prefetch of one. The Python base and
Redis references are pinned by immutable digest, and the local worker image
uses an explicit beta tag.

Tenarie Limited does not currently publish this worker through a formal image
repository. For a production source build:

1. approve and record one clean Git commit
2. build the worker from that exact commit
3. record the resulting local image ID and the immutable Python and Redis
   image digests
4. deploy that recorded image without rebuilding it from another checkout

The `tenarie-connector-worker:0.1.1-beta` tag is a convenient local label, not
an immutable release identity. Do not approve or reproduce a production
deployment from the tag alone, and do not build a production worker from a
dirty working tree. If a formal image repository is introduced later, replace
this source-build process with signed immutable image-digest publication and
verification.

Redis runs as the image's unprivileged `redis` account. Its container receives
only `REDIS_PASSWORD`; connector credentials and other worker-only environment
values are not passed into the broker container. The `redis-data` volume must
remain writable by Redis UID/GID `999:1000` so RDB and AOF persistence can
complete while the container keeps all Linux capabilities dropped.

Every normal or preview source execution has two worker-wide limits in addition
to the per-step limits in its Workflow: no more than 400 outbound provider
requests, including OAuth token requests, and no more than 600 seconds. Lower
operator values are accepted through
`TENARIE_WORKER_EXECUTION_MAX_REQUESTS` and
`TENARIE_WORKER_EXECUTION_MAX_SECONDS`; higher values are clamped. Celery also
uses 660-second soft and 720-second hard task limits as process-level backstops.

The production outbound transport does not use environment proxy variables. It
resolves and validates every HTTPS destination, connects to one address from
that exact result, and preserves the original hostname for the HTTP Host header,
TLS SNI, and certificate verification. Configure network-level egress controls
as defense in depth.

Services:

- `redis`
- `worker-poller`
- `worker-executor`

The poller claims eligible jobs from Tenarie and dispatches them into Celery.
The executor consumes the queued jobs and performs the outbound calls.

Typical flow:

```bash
cd services/connector_worker
docker compose build worker-poller
docker compose up -d redis worker-executor worker-poller
docker compose ps
docker compose logs -f redis worker-poller worker-executor
```

### Repair a Redis volume created by an earlier stack

Earlier versions of the bundled stack could start Redis as root while dropping
all Linux capabilities. On an existing `redis-data` volume, this can leave RDB
or AOF files owned by root and cause repeated errors such as:

```text
Failed opening the temp RDB file ... in server root dir /data: Permission denied
```

Preserve the broker data and repair its ownership once before starting the
updated stack:

```bash
cd services/connector_worker
docker compose stop worker-poller worker-executor redis
docker compose run --rm --no-deps \
  --user root \
  --cap-add CHOWN \
  --entrypoint chown \
  redis -R 999:1000 /data
docker compose up -d redis worker-executor worker-poller
docker compose ps
docker compose logs --tail=100 redis
```

The Redis service should become healthy without further background-save
errors. Do not work around this condition by disabling persistence or
`stop-writes-on-bgsave-error`; repair the volume ownership instead.

When local Django runs on a tenant domain such as
`http://your-tenant.tenarie.local:8000`, set
`TENARIE_DOCKER_CORE_HOST_ALIAS=your-tenant.tenarie.local` in the worker
`.env`, then recreate the worker services so the alias is injected into the
containers:

```bash
cd services/connector_worker
docker compose build worker-poller
docker compose up -d --force-recreate worker-poller worker-executor
```

Manual broker-aware healthcheck:

```bash
cd services/connector_worker
docker compose run --rm worker-poller \
  python manage.py worker_healthcheck --check-broker
```

Expected output:

```json
{"broker": "ok", "status": "ok"}
```

## Runtime commands

Run one direct claim-and-execute cycle:

```bash
cd services/connector_worker
python manage.py run_connector_worker_once
```

Run the direct polling loop:

```bash
cd services/connector_worker
python manage.py run_connector_worker
```

Run one Celery-backed poller cycle:

```bash
cd services/connector_worker
python manage.py run_connector_worker_poller_once
```

Run the Celery-backed poller loop:

```bash
cd services/connector_worker
python manage.py run_connector_worker_poller
```

Run the Celery executor:

```bash
cd services/connector_worker
celery -A config.celery worker -l info
```

## Key modules

- `runtime/worker_settings.py`: validates environment variables and normalizes runtime defaults.
- `runtime/core_url_policy.py`: enforces the worker-to-core transport policy, including the debug-only explicit HTTP allowlist exception.
- `runtime/services.py`: claim-cycle, dispatch, and execution orchestration for jobs and preview runs.
- `connectors/custom_api.py`: safe execution helpers for the approved `custom_api` source contract.
- `tenarie_client/client.py`: small HTTP client for claim, config, heartbeat, and result submission.
- `tests/`: focused regression coverage for the runtime policy, client, and source execution seams.

## Health endpoint

Run the Django app locally:

```bash
cd services/connector_worker
python manage.py runserver 0.0.0.0:8010
```

Then check:

```bash
curl http://localhost:8010/health/
```

Typical success response:

```json
{"status": "ok"}
```

If the worker is misconfigured, the response stays generic:

```json
{"message": "Healthcheck failed.", "status": "error"}
```

## Operator notes

The long-running worker commands now behave more safely:

- `SIGINT` and `SIGTERM` trigger graceful shutdown after the current cycle
- repeated control-plane failures back off instead of retrying immediately forever
- idle cycles are reported separately from hard failures

This means the normal outcomes are:

- idle: no eligible jobs were available
- success: one or more jobs were claimed or dispatched cleanly
- core unavailable: the worker could not reach Tenarie and is backing off
- runtime failure: the worker hit an unexpected local problem and is backing off

## Troubleshooting

### `TENARIE_CORE_BASE_URL must be one valid https:// URL`

The worker now requires `https://` for the Tenarie control-plane URL.

Use:

- a real Tenarie tenant URL
- or a local HTTPS reverse proxy / tunnel for development

Do not use:

- plain HTTP tenant-domain development URLs

Debug-only exception:

- `http://localhost:8000`
- `http://127.0.0.1:8000`
- loopback `http://[::1]:8000`
- one exact `http://` host or IP listed in `TENARIE_INSECURE_DEV_CORE_HOSTS`

These HTTP URLs are valid only when both `DJANGO_DEBUG=True` and `TENARIE_ALLOW_INSECURE_DEV_CORE_TRANSPORT=True`.
`TENARIE_INSECURE_DEV_CORE_HOSTS` is exact-match only. Do not use wildcards or CIDR ranges.

### `claimed=0` or `dispatched=0`

This is often normal.

Common reasons:

- no new queued connector jobs exist
- the workflow was not run yet
- the worker capability list does not match the queued job capability
- an earlier worker already claimed the available job

### Health endpoint returns `{"status":"error"}`

Check these first:

- `TENARIE_CORE_BASE_URL` is set and uses `https://`
- `TENARIE_WORKER_API_TOKEN` is present
- `TENARIE_WORKER_ID` is present
- Redis connectivity works when using the Celery-backed stack

### Source API call fails with an invalid header error

The worker now rejects malformed `Content-Length` values from upstream APIs as a non-retryable response error. Fix or proxy the remote service rather than relaxing the worker parser.

## Documentation map

Use these in this order:

1. [HOWTO_GUIDE.md](./HOWTO_GUIDE.md) for the fastest product-shaped example
2. [E2E_TEST_GUIDE.md](./E2E_TEST_GUIDE.md) for the deeper end-to-end validation pass
3. [compose.yaml](./compose.yaml) for the bundled customer-hosted stack
4. [`env.example`](./env.example) for the environment contract

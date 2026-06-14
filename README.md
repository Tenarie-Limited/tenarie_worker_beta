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

The current proven slice is intentionally narrow and production-minded:

- supported capabilities:
  - `custom_api:get_json`
  - `custom_api:linear_steps`
- supported destination families:
  - `tasks:create`
  - `vulnerabilities:create`
- supported execution model:
  - outbound `https://` source calls only
  - worker callback to Tenarie over `https://` only
  - local worker-owned secret resolution through environment references

What this worker now does well:

- fails closed when a production secret key is missing
- keeps the health endpoint minimal
- narrows Celery retries to transport failures instead of all exceptions
- validates the Tenarie control-plane base URL as `https://`
- handles malformed upstream `Content-Length` headers safely
- uses graceful shutdown and bounded retry backoff in the long-running polling commands

What is intentionally still deferred:

- compose resource limits and filesystem tightening
- external secret backend integration such as Vault
- provider SDK families beyond the current `custom_api` runtime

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

Recommended Django settings:

- `DJANGO_DEBUG=False` for production
- `DJANGO_SECRET_KEY=<unique persistent secret>` for production

Local development convenience:

- when `DJANGO_DEBUG=True`, the worker will generate an ephemeral `SECRET_KEY` automatically if one is not provided
- when `DJANGO_DEBUG=False`, startup fails if `DJANGO_SECRET_KEY` is missing or still using the placeholder pattern

The example env file is at [`.env.example`](./.env.example).
Keep your real `.env` local only; this repository includes a service-local [`.gitignore`](./.gitignore) so it is not committed by default.

## Local setup

From the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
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

If your connector auth reference uses a worker-local environment secret, add that too. Example:

```env
TENARIE_CONTROL_TESTS_SOURCE_TOKEN=<source-api-token>
```

Run validation:

```bash
python manage.py check
python -m unittest discover tests
```

## Docker and compose

The bundled customer-hosted stack lives in [compose.yaml](./compose.yaml).

Services:

- `redis`
- `worker-poller`
- `worker-executor`

The poller claims eligible jobs from Tenarie and dispatches them into Celery.
The executor consumes the queued jobs and performs the outbound calls.

Typical flow:

```bash
docker compose build
docker compose up -d redis worker-executor worker-poller
docker compose ps
docker compose logs -f redis worker-poller worker-executor
```

Manual broker-aware healthcheck:

```bash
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
python manage.py run_connector_worker_once
```

Run the direct polling loop:

```bash
python manage.py run_connector_worker
```

Run one Celery-backed poller cycle:

```bash
python manage.py run_connector_worker_poller_once
```

Run the Celery-backed poller loop:

```bash
python manage.py run_connector_worker_poller
```

Run the Celery executor:

```bash
celery -A config.celery worker -l info
```

## Health endpoint

Run the Django app locally:

```bash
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

- `http://localhost:8000`
- plain HTTP tenant-domain development URLs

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
4. [`.env.example`](./.env.example) for the environment contract

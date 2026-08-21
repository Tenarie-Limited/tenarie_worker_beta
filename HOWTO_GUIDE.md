# Connector Worker How-To Guide

This is the quickest friendly guide to prove the Tenarie connector worker with one real tenant workflow.

It uses Tenarie itself as the source API example, based on the deeper [E2E test guide](./E2E_TEST_GUIDE.md), but keeps the flow simpler and more operator-focused.

## What you will prove

By the end of this guide you will have verified that:

- Tenarie can queue a connector workflow job
- the separate connector worker can claim that job
- the worker can call a real `https://` API
- the worker can submit the result back into Tenarie
- the workflow destination can create a task from that returned record

## Example shape

This guide uses one Tenarie tenant as both:

- the workflow host
- the source API the worker reads from

Example tenant:

```text
https://your-tenant.tenarie.com
```

The workflow pattern is:

```text
GET one control test -> Create task
```

## Before you start

You need:

- access to one Tenarie tenant
- permission to manage API keys, connectors, and workflows
- a machine or container runtime where the worker can run
- outbound access from the worker to:
  - the Tenarie tenant
  - Redis, if you use the Celery-backed stack

## Step 1: Create the two API keys

You need two separate keys.

### Worker API key

In Tenarie, go to:

```text
/settings/api-keys/
```

Create a key with:

- name: `Connector Worker`
- scopes:
  - `workflow_worker:read`
  - `workflow_worker:write`

Copy the plaintext key immediately.

### Source API key

Create a second key in the same tenant with:

- name: `Control Tests Source`
- scopes:
  - `tests:read`

Copy that plaintext key too.

## Step 2: Pick one real control test

In a temporary shell:

```bash
export TENARIE_SOURCE_BASE_URL="https://your-tenant.tenarie.com"
export TENARIE_SOURCE_API_KEY="<paste-source-api-key>"
```

List a few tests:

```bash
curl -sS \
  -H "Authorization: Bearer $TENARIE_SOURCE_API_KEY" \
  "$TENARIE_SOURCE_BASE_URL/api/v1/control-tests/tests/" | \
  jq '.[:10] | map({id, code, name})'
```

Pick one stable ID and save it:

```bash
export CONTROL_TEST_ID="<real-control-test-uuid>"
```

Verify the detail endpoint:

```bash
curl -sS \
  -H "Authorization: Bearer $TENARIE_SOURCE_API_KEY" \
  "$TENARIE_SOURCE_BASE_URL/api/v1/control-tests/tests/$CONTROL_TEST_ID/" | jq
```

## Step 3: Configure the worker

From the repository root:

```bash
cp .env.example .env
```

Set:

```env
DJANGO_SECRET_KEY=replace-with-a-unique-secret-key
DJANGO_DEBUG=False

TENARIE_CORE_BASE_URL=https://your-tenant.tenarie.com
TENARIE_WORKER_API_TOKEN=<paste-worker-api-key>
TENARIE_WORKER_ID=connector-worker-1
TENARIE_WORKER_CAPABILITY_KEYS=custom_api:get_json,custom_api:linear_steps

TENARIE_CONTROL_TESTS_SOURCE_TOKEN=<paste-source-api-key>
REDIS_PASSWORD=<redis-password>
```

Important:

- `TENARIE_CORE_BASE_URL` must be `https://`
- local Docker development may use `http://` only when `DJANGO_DEBUG=True`, `TENARIE_ALLOW_INSECURE_DEV_CORE_TRANSPORT=True`, and the exact host/IP is listed in `TENARIE_INSECURE_DEV_CORE_HOSTS`
- when `TENARIE_CORE_BASE_URL` uses a local tenant hostname such as `your-tenant.tenarie.local`, set `TENARIE_DOCKER_CORE_HOST_ALIAS` to that same hostname so the Docker worker resolves it back to the host machine
- the worker resolves `TENARIE_CONTROL_TESTS_SOURCE_TOKEN` locally
- do not store plaintext tokens in source control
- the repository `.gitignore` keeps `.env` out of version control by default

## Step 4: Validate the worker locally

Create and activate a virtual environment if needed:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Then run:

```bash
python manage.py check
python manage.py run_connector_worker_once
```

Before any job exists, the expected output is:

```text
Worker cycle complete: claimed=0, succeeded=0, errors=0
```

That is a healthy idle result.

## Step 5: Create the connector

In Tenarie, open:

```text
/connectors/
```

Create:

- name: `Production Control Tests API Connector`
- family: `Custom API`
- status: `Active`
- base URL: `https://your-tenant.tenarie.com`

Then add one auth reference:

- name: `Production Control Tests Bearer`
- auth mode: `Bearer Token`
- reference key: `TENARIE_CONTROL_TESTS_SOURCE_TOKEN`
- status: `Active`

Set that auth reference as the connector default.

## Step 6: Create the workflow

Create one workflow attached to that connector:

- name: `Production Control Tests API Workflow`
- status: `Draft`

Inside the workflow canvas, create:

### Request step

- method/path:

```text
/api/v1/control-tests/tests/{{ env.CONTROL_TEST_ID }}/
```

If your current runtime uses a literal path instead of environment-template substitution for this guide, paste the real UUID directly into the path.

### Destination step

- destination: `Create Task`

Map the task fields from the response shape that Tenarie returns for the control test.

Then move the workflow to `Active`.

## Step 7: Run the worker stack

For the compose-based runtime:

```bash
docker compose build worker-poller
docker compose up -d redis worker-executor worker-poller
docker compose logs -f worker-poller worker-executor
```

If your local core URL is a tenant subdomain such as
`http://your-tenant.tenarie.local:8000`, first add this to the worker `.env`:

```env
TENARIE_DOCKER_CORE_HOST_ALIAS=your-tenant.tenarie.local
```

Then recreate the worker services:

```bash
docker compose build worker-poller
docker compose up -d --force-recreate worker-executor worker-poller
```

Or, for a quick direct run:

```bash
python manage.py run_connector_worker
```

## Step 8: Trigger the workflow

From the Tenarie workflow detail page:

- open the workflow
- choose `Activate & Run Workflow` or `Run Workflow`, depending on current status

Then switch to the workflow `Execution History` tab.

## Step 9: Confirm success

You are looking for:

- the workflow run appears in `Execution History`
- the run reaches `Completed`
- the result is `Success`
- one task is created or linked from the returned control-test record

Expected worker logs are usually one of:

```text
Worker poller cycle complete: claimed=1, dispatched=1, errors=0
```

and then:

```text
Worker cycle complete: claimed=1, succeeded=1, errors=0
```

## If something goes wrong

### The worker says `claimed=0`

Check:

- the workflow is active
- you actually triggered a fresh run
- the worker capability list includes the workflow capability

### The worker refuses the Tenarie base URL

The worker now requires `TENARIE_CORE_BASE_URL` to be `https://`. Plain HTTP is rejected by design.

### The source API call fails

Check:

- the connector base URL is correct
- the auth reference key matches the local environment variable name exactly
- the source API key still has `tests:read`

## When to use the deeper guide

Use [E2E_TEST_GUIDE.md](./E2E_TEST_GUIDE.md) when you want:

- the fuller validation story
- more exact example payloads
- more troubleshooting depth
- a stronger proof pass before customer rollout

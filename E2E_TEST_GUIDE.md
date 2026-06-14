# Connector Worker End-to-End Guide

This guide walks through one full end-to-end test of the Tenarie connector worker using a real Tenarie tenant.

If you want the shortest possible walkthrough, start with [HOWTO_GUIDE.md](./HOWTO_GUIDE.md).
Use this guide when you want the fuller setup, validation, and troubleshooting flow.

## What this guide covers

By the end of this guide, you will have verified that:

- Tenarie can queue a connector workflow run
- the separate connector worker can claim that job
- the worker can call a real HTTPS API
- the worker can send the result back to Tenarie
- the workflow destination can create a task from that returned record

The example flow is intentionally simple:

```text
GET one control test -> Create task
```

This keeps the first validation run easy to follow and avoids accidental bulk task creation.

## Before you begin

You will need:

- access to one Tenarie tenant
- one user who can manage API keys, connectors, and workflows
- a worker runtime where you can set environment variables
- outbound network access from the worker to:
  - your Tenarie tenant
  - Redis, if you use the Celery-backed stack

For the examples below, replace placeholder values such as:

- `https://your-tenant.tenarie.com`
- `<worker-api-token>`
- `<source-api-token>`
- `<control-test-id>`

Important:

- use one API key for the worker callback flow
- use a separate API key for the source API call
- do not commit plaintext keys to source control

## Architecture at a glance

This walkthrough uses Tenarie in two roles:

- Tenarie hosts the workflow and receives the worker result
- the same Tenarie tenant also acts as the source API the worker calls

That means you are testing the full loop:

1. Tenarie queues a connector job
2. the worker claims the job
3. the worker reads one control test from the source API
4. the worker sends the normalized result back to Tenarie
5. the workflow destination creates a task

## Step 1: Create two API keys

You need two separate keys in the same tenant.

### Worker API key

In Tenarie, open:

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

Create a second key with:

- name: `Control Tests Source`
- scopes:
  - `tests:read`

Copy that plaintext key too.

## Step 2: Choose one real control test

This guide uses one control-test detail record rather than the full list endpoint.

In a temporary shell:

```bash
export TENARIE_SOURCE_BASE_URL="https://your-tenant.tenarie.com"
export TENARIE_SOURCE_API_KEY="<source-api-token>"
```

List a few available tests:

```bash
curl -sS \
  -H "Authorization: Bearer $TENARIE_SOURCE_API_KEY" \
  "$TENARIE_SOURCE_BASE_URL/api/v1/control-tests/tests/" | \
  jq '.[:10] | map({id, code, name, status})'
```

Pick one stable ID and export it:

```bash
export CONTROL_TEST_ID="<control-test-id>"
```

Validate that record:

```bash
curl -sS \
  -H "Authorization: Bearer $TENARIE_SOURCE_API_KEY" \
  "$TENARIE_SOURCE_BASE_URL/api/v1/control-tests/tests/$CONTROL_TEST_ID/" | jq
```

You should see fields such as:

- `id`
- `code`
- `name`
- `description`
- `test_objective`

## Step 3: Configure the worker

From the repository root:

```bash
cp .env.example .env
```

Set at least:

```env
DJANGO_SECRET_KEY=replace-with-a-unique-secret-key
DJANGO_DEBUG=False

TENARIE_CORE_BASE_URL=https://your-tenant.tenarie.com
TENARIE_WORKER_API_TOKEN=<worker-api-token>
TENARIE_WORKER_ID=connector-worker-e2e-1
TENARIE_WORKER_CAPABILITY_KEYS=custom_api:get_json,custom_api:linear_steps

TENARIE_CONTROL_TESTS_SOURCE_TOKEN=<source-api-token>
REDIS_PASSWORD=<redis-password>
```

Notes:

- `TENARIE_CORE_BASE_URL` must use `https://`
- the worker resolves `TENARIE_CONTROL_TESTS_SOURCE_TOKEN` locally
- the source token is not stored in Tenarie as plaintext
- the repository `.gitignore` keeps `.env` out of version control by default

### Local validation

Create and activate a local virtual environment if needed:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python manage.py check
python manage.py run_connector_worker_once
```

Expected idle output before you queue a run:

```text
Worker cycle complete: claimed=0, succeeded=0, errors=0
```

That is a healthy idle result.

### Docker rebuild

If you run the worker through Docker and changed local worker code, rebuild before retesting:

```bash
docker rmi tenarie-connector-worker || true
docker build --no-cache -t tenarie-connector-worker .
```

## Step 4: Create the connector

In Tenarie, open:

```text
/connectors/
```

Create a connector with:

- name: `Control Tests API Connector`
- description: `Calls the Tenarie Control Tests API through the connector worker.`
- family: `Custom API`
- status: `Active`
- base URL: `https://your-tenant.tenarie.com`

Leave the advanced JSON at its default values unless you need a specific override.

## Step 5: Create the auth reference

On that connector, add one auth reference with:

- name: `Control Tests Bearer`
- status: `Active`
- auth mode: `Bearer Token`
- reference key: `TENARIE_CONTROL_TESTS_SOURCE_TOKEN`

Metadata JSON:

```json
{
  "headers": {},
  "notes": "Worker-local bearer token for the Control Tests API."
}
```

Then set that auth reference as the connector default.

This is the important security boundary:

- Tenarie stores the reference key
- the worker resolves the real token locally

## Step 6: Create the workflow

Open:

```text
/workflows/
```

Create a workflow with:

- name: `Control Tests API Workflow`
- description: `Fetch one control-test record and route it into a task.`
- connector: `Control Tests API Connector`
- status: `Draft`

Then add the following steps.

### Step 6.1: Add the request step

Add a `Connector GET` step with:

- path: `/api/v1/control-tests/tests/<CONTROL_TEST_ID>/`
- auth reference: `Control Tests Bearer`
- query params: blank
- timeout seconds: `30`
- max response bytes: `1048576`

Replace `<CONTROL_TEST_ID>` with the real ID you chose earlier.

Save the step.

### Step 6.2: Add the destination step

Add a `Create Task` destination step with:

- record source: `get_1.records`
- owner: blank
- task title template: `{{ record.code }} - {{ record.name }}`
- additional information template: `{{ record.description }}`

Why `get_1.records` still works:

- the source API returns one JSON object
- the worker normalizes that object into one record inside `records`

Save the step.

### Step 6.3: Activate the workflow

When the connector and both steps are saved cleanly, change the workflow status to `Active`.

## Step 7: Queue a workflow run

Open the workflow detail page and run it from the normal Tenarie UI flow.

After you submit the run, Tenarie should create:

- one workflow execution
- one source step execution
- one queued connector job

At this stage the run is usually waiting for worker execution.

## Step 8: Execute the worker

From the repository root, run one worker cycle:

```bash
python manage.py run_connector_worker_once
```

If you use Docker instead:

```bash
docker run --rm \
  --env-file .env \
  tenarie-connector-worker \
  python manage.py run_connector_worker_once
```

Expected success output:

```text
Worker cycle complete: claimed=1, succeeded=1, errors=0
```

If you run it again immediately without queueing a new workflow run:

```bash
python manage.py run_connector_worker_once
```

Expected idle output:

```text
Worker cycle complete: claimed=0, succeeded=0, errors=0
```

That second result is normal.

## Step 9: Verify the result in Tenarie

### Workflow execution list

Open:

```text
/workflows/executions/
```

Expected:

- status: `Completed`
- result: `Success`

### Workflow execution detail

Expected:

- the source step shows success
- the connector job shows success
- one destination outcome is present

### Task outcome

Expected:

- one task was created or linked
- the task title matches the control test `code` and `name`
- the task body or additional information matches the control test `description`

## What this test proves

This guide validates the current public worker flow:

- the worker can authenticate to Tenarie with a worker API token
- the worker can resolve a source token locally from a reference key
- the connector can fetch one real control-test record
- the workflow runtime can normalize that record into routable output
- the destination adapter can create a task from the returned data

## Troubleshooting

### The worker says `claimed=0`

Check:

- the workflow is `Active`
- you submitted a fresh manual run
- the run created a queued connector job
- the worker token includes both `workflow_worker:read` and `workflow_worker:write`
- the worker capability list includes `custom_api:get_json`

### The source API returns `401`

Check:

- the auth reference is attached to the request step
- the worker environment contains `TENARIE_CONTROL_TESTS_SOURCE_TOKEN`
- the source API key is active
- the source API key still has `tests:read`

### The source API returns `403`

Check:

- the source API key belongs to the same tenant
- the source API key has the intended read scope
- the endpoint path is the detail endpoint, not a different route

### The workflow run stays queued

Check:

- `TENARIE_CORE_BASE_URL` is exactly your tenant HTTPS URL
- the worker token belongs to the same tenant
- the connector base URL is correct
- the request path uses a real control-test UUID

### The worker still fails after you changed local code

Check:

- you rebuilt the Docker image
- you are not using an older cached image
- you queued a fresh workflow run after the rebuild

Recommended reset:

```bash
docker rmi tenarie-connector-worker || true
docker build --no-cache -t tenarie-connector-worker .
```

### Too many tasks were created

That usually means the request step is using the list endpoint instead of the detail endpoint.

Use:

```text
/api/v1/control-tests/tests/<CONTROL_TEST_ID>/
```

Do not use:

```text
/api/v1/control-tests/tests/
```

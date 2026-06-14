# Security Policy

## Scope

This repository contains the Tenarie connector worker beta runtime. It is
publicly visible for review, customer download, and integration, but it is not
open source software.

If you believe you have found a security issue in this worker, report it
privately to Tenarie.

## Reporting

Send reports to:

- `dev@tenarie.com`

Please do not open public GitHub issues, pull requests, or discussions for
suspected vulnerabilities before Tenarie has had a reasonable opportunity to
review and respond.

## What To Include

Please include as much of the following as you can:

- a clear description of the issue
- the affected file, endpoint, command, or workflow
- reproduction steps
- any required configuration or environment assumptions
- proof-of-concept requests, payloads, or screenshots when helpful
- the potential impact
- any suggested mitigation if you have one

Please redact secrets, tokens, credentials, customer data, and private URLs
before sending logs or evidence.

## Supported Scope

Tenarie will review reports that affect:

- the current beta worker code in this repository
- the latest documented worker setup flow
- worker health, polling, callback, outbound request, secret-handling, and
  redaction behavior

Tenarie may decline to treat issues as in-scope where they arise solely from:

- local customer infrastructure outside the worker
- unsupported forks or heavily modified private versions
- insecure customer secret handling or deployment choices that contradict the
  repository guidance

## Beta Status

This worker is beta software. It may contain incomplete features, known or
unknown defects, or missing hardening. Users are expected to review the code,
read the provided documentation, and validate the worker in their own
environment before use.

## Response Expectations

Tenarie will make a reasonable effort to review valid reports and determine
appropriate next steps. Response timing may vary, and this repository does not
offer a bug bounty or a guaranteed remediation SLA.

## Safe Harbor

Tenarie appreciates good-faith security research that aims to improve the
security of this worker. Please avoid:

- accessing data that is not your own
- disrupting customer systems or availability
- modifying, deleting, or exfiltrating live data
- social engineering, spam, or physical attacks

If you are unsure whether a test is safe, stop and report the concern instead
of continuing.

from __future__ import annotations

import base64
import json
import os
import socket
from unittest import TestCase
from unittest.mock import MagicMock, patch

import requests

from connectors.constants import (
    MAX_ITERATION_SOURCE_RECORDS_PER_STEP,
    MAX_OAUTH_TOKEN_RESPONSE_BYTES,
    MAX_OUTPUT_RECORDS_PER_STEP,
)
from connectors.custom_api import (
    _ExecutionBudget,
    _PinnedHTTPSAdapter,
    _ResolvedDestination,
    WorkerExecutionError,
    custom_api_execution_budget,
    execute_custom_api_execution_plan,
    execute_custom_api_get,
    execute_custom_api_linear_steps,
)


class _FakeResponse:
    def __init__(
        self,
        *,
        status_code: int = 200,
        headers: dict | None = None,
        json_payload=None,
        content: bytes = b"",
        chunks: list[bytes] | None = None,
        json_exception: Exception | None = None,
    ) -> None:
        self.status_code = status_code
        self.headers = headers or {"Content-Type": "application/json"}
        self._json_payload = json_payload
        self.content = content or b"{}"
        self._chunks = list(chunks) if chunks is not None else [self.content]
        self._json_exception = json_exception
        self.closed = False

    def json(self):
        if self._json_exception is not None:
            raise self._json_exception
        return self._json_payload

    def iter_content(self, chunk_size=65536):
        del chunk_size
        yield from self._chunks

    def close(self):
        self.closed = True


class _FakeSession:
    def __init__(self, response: _FakeResponse) -> None:
        self.response = response
        self.last_kwargs = None

    def get(self, url, **kwargs):
        self.last_kwargs = {"method": "GET", "url": url, **kwargs}
        return self.response

    def post(self, url, **kwargs):
        self.last_kwargs = {"method": "POST", "url": url, **kwargs}
        return self.response


class _SequenceSession:
    def __init__(self, responses: list[_FakeResponse]) -> None:
        self.responses = list(responses)
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append({"method": "GET", "url": url, **kwargs})
        return self.responses.pop(0)

    def post(self, url, **kwargs):
        self.calls.append({"method": "POST", "url": url, **kwargs})
        return self.responses.pop(0)


class CustomApiExecutionTests(TestCase):
    def test_pinned_https_adapter_connects_to_validated_ip_with_original_tls_host(self):
        destination = _ResolvedDestination(
            hostname="api.example.com",
            port=443,
            ip_address="8.8.8.8",
        )
        adapter = _PinnedHTTPSAdapter(destination=destination)
        adapter.poolmanager.connection_from_host = MagicMock(return_value=object())
        prepared_request = requests.Request(
            "GET",
            "https://api.example.com/findings",
            headers={"Host": "api.example.com"},
        ).prepare()

        adapter.get_connection_with_tls_context(
            prepared_request,
            verify=True,
            proxies={},
            cert=None,
        )

        call_kwargs = adapter.poolmanager.connection_from_host.call_args.kwargs
        self.assertEqual(call_kwargs["host"], "8.8.8.8")
        self.assertEqual(call_kwargs["scheme"], "https")
        self.assertEqual(call_kwargs["pool_kwargs"]["assert_hostname"], "api.example.com")
        self.assertEqual(call_kwargs["pool_kwargs"]["server_hostname"], "api.example.com")
        self.assertEqual(prepared_request.headers["Host"], "api.example.com")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execution_request_budget_is_shared_across_source_calls(self, _mock_getaddrinfo):
        session = _SequenceSession(
            [
                _FakeResponse(json_payload=[], content=b"[]"),
                _FakeResponse(json_payload=[], content=b"[]"),
            ]
        )
        payload = {
            "base_url": "https://api.example.com",
            "request": {"path": "/findings", "query_params": {}},
            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
            "auth": {"mode": "none"},
        }

        with self.assertRaises(WorkerExecutionError) as exc:
            with custom_api_execution_budget(max_requests=1, max_seconds=600):
                execute_custom_api_get(
                    payload,
                    connect_timeout_seconds=5,
                    read_timeout_seconds=30,
                    session=session,
                )
                execute_custom_api_get(
                    payload,
                    connect_timeout_seconds=5,
                    read_timeout_seconds=30,
                    session=session,
                )

        self.assertEqual(exc.exception.category, "execution_request_budget_exceeded")
        self.assertEqual(len(session.calls), 1)

    @patch("connectors.custom_api.monotonic", return_value=601.0)
    def test_execution_time_budget_fails_before_outbound_resolution(self, _mock_monotonic):
        with self.assertRaises(WorkerExecutionError) as exc:
            _ExecutionBudget(
                max_requests=1,
                max_seconds=600,
                started_at=0.0,
            ).reserve_request()

        self.assertEqual(exc.exception.category, "execution_time_budget_exceeded")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_supports_single_request_mode(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload=[{"title": "First"}],
                content=b'[{"title":"First"}]',
            )
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(result.records[0]["title"], "First")
        self.assertEqual(session.last_kwargs["method"], "GET")
        self.assertEqual(session.last_kwargs["url"], "https://api.example.com/findings")

    @patch.dict(os.environ, {"GITHUB_API_TOKEN": "github-token"}, clear=False)
    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execution_plan_sends_bounded_static_provider_headers(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload=[],
                content=b"[]",
            )
        )

        execute_custom_api_execution_plan(
            {
                "base_url": "https://api.github.com",
                "auth": {
                    "strategy": "static_bearer",
                    "secret_backend": "environment",
                    "secret_bindings": {"token": "GITHUB_API_TOKEN"},
                    "public_config": {},
                },
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "request_headers": {
                        "Accept": "application/vnd.github+json",
                        "X-GitHub-Api-Version": "2026-03-10",
                    },
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/user/repos", "query_params": {}},
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(
            session.last_kwargs["headers"]["Accept"],
            "application/vnd.github+json",
        )
        self.assertEqual(
            session.last_kwargs["headers"]["X-GitHub-Api-Version"],
            "2026-03-10",
        )
        self.assertEqual(
            session.last_kwargs["headers"]["Authorization"],
            "Bearer github-token",
        )

    @patch.dict(
        os.environ,
        {"SNYK_API_TOKEN": "token snyk-test-token"},
        clear=False,
    )
    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execution_plan_supports_snyk_json_api_media_type(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                headers={"Content-Type": "application/vnd.api+json; charset=utf-8"},
                json_payload={"data": []},
                content=b'{"data":[]}',
            )
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.snyk.io/rest",
                "auth": {
                    "strategy": "static_header",
                    "secret_backend": "environment",
                    "secret_bindings": {"secret": "SNYK_API_TOKEN"},
                    "public_config": {"header_name": "Authorization"},
                },
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "request_headers": {
                        "Accept": "application/vnd.api+json",
                    },
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {
                                "path": "/orgs/example/projects",
                                "query_params": {"version": "2024-10-15"},
                            },
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "response_handling": {"records_path": "data"},
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(result.records, [])
        self.assertEqual(
            session.last_kwargs["headers"]["Accept"],
            "application/vnd.api+json",
        )
        self.assertEqual(
            session.last_kwargs["headers"]["Authorization"],
            "token snyk-test-token",
        )

    @patch.dict(
        os.environ,
        {"SENTINELONE_API_TOKEN": "ApiToken sentinel-one-test-token"},
        clear=False,
    )
    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execution_plan_supports_sentinel_one_api_token_header(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload={
                    "pagination": {"nextCursor": None, "totalItems": 1},
                    "errors": [],
                    "data": [],
                },
                content=(
                    b'{"pagination":{"nextCursor":null,"totalItems":1},'
                    b'"errors":[],"data":[]}'
                ),
            )
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://example.sentinelone.net",
                "auth": {
                    "strategy": "static_header",
                    "secret_backend": "environment",
                    "secret_bindings": {
                        "secret": "SENTINELONE_API_TOKEN"
                    },
                    "public_config": {"header_name": "Authorization"},
                },
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "request_headers": {"Accept": "application/json"},
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {
                                "path": "/web/api/v2.1/agents",
                                "query_params": {"countOnly": True},
                            },
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "response_handling": {"records_path": "$"},
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(result.records[0]["pagination"]["totalItems"], 1)
        self.assertEqual(
            session.last_kwargs["headers"]["Authorization"],
            "ApiToken sentinel-one-test-token",
        )

    def test_execution_plan_rejects_unapproved_static_provider_header(self):
        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "request_headers": {
                            "Authorization": "Bearer committed-token"
                        },
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {
                                    "path": "/findings",
                                    "query_params": {},
                                },
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=_FakeSession(
                    _FakeResponse(json_payload=[], content=b"[]")
                ),
            )

        self.assertEqual(exc.exception.category, "invalid_request_configuration")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_supports_records_path_extraction(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload={"data": {"items": [{"title": "Nested"}]}},
                content=b'{"data":{"items":[{"title":"Nested"}]}}',
            )
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "response_handling": {"records_path": "data.items"},
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(result.records[0]["title"], "Nested")
        self.assertEqual(result.summary["records_path"], "data.items")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_supports_child_record_expansion(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload={
                    "firewalls": [
                        {
                            "id": "fw-1",
                            "name": "Primary",
                            "status": "active",
                            "inbound_rules": [
                                {"protocol": "tcp"},
                                {"protocol": "udp"},
                            ],
                        }
                    ]
                },
                content=(
                    b'{"firewalls":[{"id":"fw-1","name":"Primary","status":"active",'
                    b'"inbound_rules":[{"protocol":"tcp"},{"protocol":"udp"}]}]}'
                ),
            )
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/firewalls", "query_params": {}},
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "response_handling": {
                                "records_path": "firewalls",
                                "child_records_path": "inbound_rules",
                                "preserved_parent_fields": ["id", "name", "status"],
                            },
                            "normalization": {
                                "mode": "records_contract_v1",
                                "field_mappings": [
                                    {
                                        "output_field": "firewall_id",
                                        "source_path": "parent_context.id",
                                    }
                                ],
                                "field_coercions": [],
                            },
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(len(result.records), 2)
        self.assertEqual(result.records[0]["protocol"], "tcp")
        self.assertEqual(result.records[0]["firewall_id"], "fw-1")
        self.assertEqual(
            result.records[0]["parent_context"],
            {"id": "fw-1", "name": "Primary", "status": "active"},
        )
        self.assertEqual(result.summary["child_records_path"], "inbound_rules")
        self.assertEqual(result.summary["parent_records_count"], 1)
        self.assertEqual(result.summary["child_records_count"], 2)

    def test_execute_custom_api_execution_plan_rejects_unknown_contract_version(self):
        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v2",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {"path": "/findings", "query_params": {}},
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "output_alias": "get_1",
                            }
                        ],
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
            )

        self.assertEqual(exc.exception.category, "unsupported_execution_plan")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_supports_page_number_pagination(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"data": {"items": [{"title": "Page 1"}]}},
                    content=b'{"data":{"items":[{"title":"Page 1"}]}}',
                ),
                _FakeResponse(
                    json_payload={"data": {"items": [{"title": "Page 2"}]}},
                    content=b'{"data":{"items":[{"title":"Page 2"}]}}',
                ),
                _FakeResponse(
                    json_payload={"data": {"items": []}},
                    content=b'{"data":{"items":[]}}',
                ),
            ]
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {"status": "open"}},
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "pagination": {
                                "mode": "page_number",
                                "page_param": "page",
                                "start_page": 1,
                                "max_pages": 5,
                            },
                            "response_handling": {"records_path": "data.items"},
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual([record["title"] for record in result.records], ["Page 1", "Page 2"])
        self.assertEqual(result.summary["pagination"]["pages_fetched"], 3)
        self.assertEqual(result.summary["pagination"]["stopped_reason"], "empty_page")
        self.assertEqual(
            [call["params"]["page"] for call in session.calls],
            [1, 2, 3],
        )

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_page_number_pagination_supports_explicit_response_root(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload=[{"id": 1, "visibility": "private"}],
                    content=b'[{"id":1,"visibility":"private"}]',
                ),
                _FakeResponse(
                    json_payload=[],
                    content=b"[]",
                ),
            ]
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {
                                "path": "/repositories",
                                "query_params": {"per_page": 50},
                            },
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "pagination": {
                                "mode": "page_number",
                                "page_param": "page",
                                "start_page": 1,
                                "max_pages": 5,
                            },
                            "response_handling": {"records_path": "$"},
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(
            result.records,
            [{"id": 1, "visibility": "private"}],
        )
        self.assertEqual(result.summary["pagination"]["pages_fetched"], 2)
        self.assertEqual(result.summary["pagination"]["stopped_reason"], "empty_page")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_page_number_pagination_rejects_repeated_nonempty_page_content(
        self,
        _mock_getaddrinfo,
    ):
        repeated_content = b'{"data":{"items":[{"title":"Repeated"}]}}'
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"data": {"items": [{"title": "Repeated"}]}},
                    content=repeated_content,
                ),
                _FakeResponse(
                    json_payload={"data": {"items": [{"title": "Repeated"}]}},
                    content=repeated_content,
                ),
            ]
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {
                                    "path": "/findings",
                                    "query_params": {},
                                },
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "pagination": {
                                    "mode": "page_number",
                                    "page_param": "page",
                                    "start_page": 1,
                                    "max_pages": 5,
                                },
                                "response_handling": {
                                    "records_path": "data.items"
                                },
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_response_shape")
        self.assertFalse(exc.exception.retryable)
        self.assertEqual(
            [call["params"]["page"] for call in session.calls],
            [1, 2],
        )

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_supports_offset_limit_pagination(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"data": {"items": [{"title": "Batch 1"}, {"title": "Batch 2"}]}},
                    content=b'{"data":{"items":[{"title":"Batch 1"},{"title":"Batch 2"}]}}',
                ),
                _FakeResponse(
                    json_payload={"data": {"items": [{"title": "Batch 3"}]}},
                    content=b'{"data":{"items":[{"title":"Batch 3"}]}}',
                ),
            ]
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {"status": "open"}},
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "pagination": {
                                "mode": "offset_limit",
                                "offset_param": "offset",
                                "limit_param": "limit",
                                "start_offset": 0,
                                "page_size": 2,
                                "max_pages": 5,
                            },
                            "response_handling": {"records_path": "data.items"},
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(
            [record["title"] for record in result.records],
            ["Batch 1", "Batch 2", "Batch 3"],
        )
        self.assertEqual(result.summary["pagination"]["pages_fetched"], 2)
        self.assertEqual(result.summary["pagination"]["stopped_reason"], "short_page")
        self.assertEqual(
            [(call["params"]["offset"], call["params"]["limit"]) for call in session.calls],
            [(0, 2), (2, 2)],
        )

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_page_number_continuation_returns_next_numeric_position(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"data": {"items": [{"title": "Page 4"}]}},
                    content=b'{"data":{"items":[{"title":"Page 4"}]}}',
                ),
                _FakeResponse(
                    json_payload={"data": {"items": [{"title": "Page 5"}]}},
                    content=b'{"data":{"items":[{"title":"Page 5"}]}}',
                ),
            ]
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "pagination": {
                                "mode": "page_number",
                                "page_param": "page",
                                "start_page": 4,
                                "max_pages": 2,
                                "continuation": {"enabled": True, "max_partitions": 5},
                            },
                            "response_handling": {"records_path": "data.items"},
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(
            result.summary["pagination"]["continuation"],
            {
                "request_step_key": "get_1",
                "mode": "page_number",
                "has_more": True,
                "resume_value": 6,
            },
        )
        self.assertEqual([call["params"]["page"] for call in session.calls], [4, 5])

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_page_number_pagination_rejects_combined_record_overflow(
        self,
        _mock_getaddrinfo,
    ):
        first_page = {
            "data": {
                "items": [{"id": f"first-{index}"} for index in range(300)]
            }
        }
        second_page = {
            "data": {
                "items": [{"id": f"second-{index}"} for index in range(300)]
            }
        }
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload=first_page,
                    content=json.dumps(first_page).encode("utf-8"),
                ),
                _FakeResponse(
                    json_payload=second_page,
                    content=json.dumps(second_page).encode("utf-8"),
                ),
            ]
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {
                                    "path": "/findings",
                                    "query_params": {},
                                },
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 200000,
                                },
                                "pagination": {
                                    "mode": "page_number",
                                    "page_param": "page",
                                    "start_page": 1,
                                    "max_pages": 2,
                                },
                                "response_handling": {
                                    "records_path": "data.items"
                                },
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "response_limit_exceeded")
        self.assertEqual(
            exc.exception.details["stage"],
            "page_number_pagination",
        )
        self.assertEqual(
            exc.exception.details["max_records"],
            MAX_OUTPUT_RECORDS_PER_STEP,
        )

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_supports_cursor_token_pagination(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={
                        "data": {"items": [{"title": "Batch 1"}]},
                        "pagination": {"next_cursor": "abc123"},
                    },
                    content=(
                        b'{"data":{"items":[{"title":"Batch 1"}]},'
                        b'"pagination":{"next_cursor":"abc123"}}'
                    ),
                ),
                _FakeResponse(
                    json_payload={
                        "data": {"items": [{"title": "Batch 2"}]},
                        "pagination": {"next_cursor": ""},
                    },
                    content=(
                        b'{"data":{"items":[{"title":"Batch 2"}]},'
                        b'"pagination":{"next_cursor":""}}'
                    ),
                ),
            ]
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {"status": "open"}},
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "pagination": {
                                "mode": "cursor_token",
                                "cursor_param": "cursor",
                                "next_cursor_path": "pagination.next_cursor",
                                "page_size_param": "limit",
                                "page_size": 2,
                                "max_pages": 5,
                            },
                            "response_handling": {"records_path": "data.items"},
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(
            [record["title"] for record in result.records],
            ["Batch 1", "Batch 2"],
        )
        self.assertEqual(result.summary["pagination"]["pages_fetched"], 2)
        self.assertEqual(result.summary["pagination"]["stopped_reason"], "missing_cursor")
        self.assertEqual(
            [call["params"] for call in session.calls],
            [
                {"status": "open", "limit": 2},
                {"status": "open", "limit": 2, "cursor": "abc123"},
            ],
        )

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_supports_next_link_pagination(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={
                        "data": {"items": [{"title": "Page 1"}]},
                        "pagination": {"next": "/findings?page=2"},
                    },
                    content=(
                        b'{"data":{"items":[{"title":"Page 1"}]},'
                        b'"pagination":{"next":"/findings?page=2"}}'
                    ),
                ),
                _FakeResponse(
                    json_payload={
                        "data": {"items": [{"title": "Page 2"}]},
                        "pagination": {"next": ""},
                    },
                    content=(
                        b'{"data":{"items":[{"title":"Page 2"}]},'
                        b'"pagination":{"next":""}}'
                    ),
                ),
            ]
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {"status": "open"}},
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "pagination": {
                                "mode": "next_link",
                                "next_link_path": "pagination.next",
                                "max_pages": 5,
                            },
                            "response_handling": {"records_path": "data.items"},
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(
            [record["title"] for record in result.records],
            ["Page 1", "Page 2"],
        )
        self.assertEqual(result.summary["pagination"]["pages_fetched"], 2)
        self.assertEqual(result.summary["pagination"]["stopped_reason"], "missing_next_link")
        self.assertEqual(session.calls[0]["url"], "https://api.example.com/findings")
        self.assertEqual(session.calls[0]["params"], {"status": "open"})
        self.assertEqual(session.calls[1]["url"], "https://api.example.com/findings?page=2")
        self.assertIsNone(session.calls[1]["params"])

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_applies_checkpoint_query_param_sync(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload={
                    "data": {"items": [{"title": "Finding 1"}]},
                    "pagination": {"next_cursor": "2026-06-25T01:00:00Z"},
                },
                content=(
                    b'{"data":{"items":[{"title":"Finding 1"}]},'
                    b'"pagination":{"next_cursor":"2026-06-25T01:00:00Z"}}'
                ),
            )
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {"status": "open"}},
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "checkpointing": {
                                "mode": "query_param_value",
                                "request_param": "updated_after",
                                "response_path": "pagination.next_cursor",
                                "current_value": "2026-06-25T00:00:00Z",
                            },
                            "response_handling": {"records_path": "data.items"},
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(
            session.last_kwargs["params"],
            {
                "status": "open",
                "updated_after": "2026-06-25T00:00:00Z",
            },
        )
        self.assertEqual(
            result.summary["checkpoint"]["next_value"],
            "2026-06-25T01:00:00Z",
        )
        self.assertEqual(result.summary["checkpoint"]["step_key"], "get_1")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_rejects_invalid_checkpoint_value_type(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload={
                    "data": {"items": [{"title": "Finding 1"}]},
                    "pagination": {"next_cursor": {"token": "abc123"}},
                },
                content=(
                    b'{"data":{"items":[{"title":"Finding 1"}]},'
                    b'"pagination":{"next_cursor":{"token":"abc123"}}}'
                ),
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {"path": "/findings", "query_params": {}},
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "checkpointing": {
                                    "mode": "query_param_value",
                                    "request_param": "updated_after",
                                    "response_path": "pagination.next_cursor",
                                },
                                "response_handling": {"records_path": "data.items"},
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_response_shape")

    def test_execute_custom_api_execution_plan_rejects_non_numeric_pagination_bounds(self):
        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {"path": "/findings", "query_params": {}},
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "pagination": {
                                    "mode": "page_number",
                                    "page_param": "page",
                                    "start_page": "first",
                                    "max_pages": 5,
                                },
                                "response_handling": {"records_path": "data.items"},
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
            )

        self.assertEqual(exc.exception.category, "invalid_request_configuration")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_rejects_cross_origin_next_link(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={
                        "data": {"items": [{"title": "Page 1"}]},
                        "pagination": {"next": "https://evil.example.com/findings?page=2"},
                    },
                    content=(
                        b'{"data":{"items":[{"title":"Page 1"}]},'
                        b'"pagination":{"next":"https://evil.example.com/findings?page=2"}}'
                    ),
                ),
            ]
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {"path": "/findings", "query_params": {}},
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "pagination": {
                                    "mode": "next_link",
                                    "next_link_path": "pagination.next",
                                    "max_pages": 5,
                                },
                                "response_handling": {"records_path": "data.items"},
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_response_shape")

    def test_execute_custom_api_execution_plan_rejects_non_numeric_offset_limit_bounds(self):
        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {"path": "/findings", "query_params": {}},
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "pagination": {
                                    "mode": "offset_limit",
                                    "offset_param": "offset",
                                    "limit_param": "limit",
                                    "start_offset": "zero",
                                    "page_size": 100,
                                    "max_pages": 5,
                                },
                                "response_handling": {"records_path": "data.items"},
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
            )

        self.assertEqual(exc.exception.category, "invalid_request_configuration")

    def test_execute_custom_api_execution_plan_rejects_non_numeric_cursor_page_size(self):
        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {"path": "/findings", "query_params": {}},
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "pagination": {
                                    "mode": "cursor_token",
                                    "cursor_param": "cursor",
                                    "next_cursor_path": "pagination.next_cursor",
                                    "page_size_param": "limit",
                                    "page_size": "large",
                                    "max_pages": 5,
                                },
                                "response_handling": {"records_path": "data.items"},
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
            )

        self.assertEqual(exc.exception.category, "invalid_request_configuration")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_applies_field_coercions(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload={
                    "data": {
                        "items": [
                            {
                                "score": "7",
                                "enabled": "true",
                                "tags": "external, internet-facing",
                            }
                        ]
                    }
                },
                content=(
                    b'{"data":{"items":[{"score":"7","enabled":"true",'
                    b'"tags":"external, internet-facing"}]}}'
                ),
            )
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "response_handling": {"records_path": "data.items"},
                            "normalization": {
                                "mode": "records_contract_v1",
                                "field_coercions": [
                                    {"field": "score", "coerce_to": "integer"},
                                    {"field": "enabled", "coerce_to": "boolean"},
                                    {"field": "tags", "coerce_to": "string_list"},
                                ],
                            },
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(result.records[0]["score"], 7)
        self.assertTrue(result.records[0]["enabled"])
        self.assertEqual(result.records[0]["tags"], ["external", "internet-facing"])
        self.assertEqual(result.summary["field_coercions_count"], 3)
        self.assertEqual(result.summary["field_coercions_applied"], 3)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_applies_field_mappings_before_coercions(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload={
                    "data": {
                        "items": [
                            {
                                "id": "asset-1",
                                "attributes": {"score": "7"},
                            }
                        ]
                    }
                },
                content=(
                    b'{"data":{"items":[{"id":"asset-1","attributes":{"score":"7"}}]}}'
                ),
            )
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "single_request",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "response_handling": {"records_path": "data.items"},
                            "normalization": {
                                "mode": "records_contract_v1",
                                "field_allowlist": [
                                    "asset_id",
                                    "metadata",
                                    "score",
                                ],
                                "field_mappings": [
                                    {"output_field": "asset_id", "source_path": "id"},
                                    {
                                        "output_field": "metadata.source",
                                        "constant_value": "digitalocean",
                                    },
                                    {
                                        "output_field": "score",
                                        "source_path": "attributes.score",
                                    },
                                ],
                                "field_coercions": [
                                    {"field": "score", "coerce_to": "integer"},
                                ],
                            },
                            "output_alias": "get_1",
                        }
                    ],
                    "final_output_alias": "get_1",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(result.records[0]["asset_id"], "asset-1")
        self.assertEqual(result.records[0]["metadata"]["source"], "digitalocean")
        self.assertEqual(result.records[0]["score"], 7)
        self.assertNotIn("id", result.records[0])
        self.assertNotIn("attributes", result.records[0])
        self.assertEqual(result.summary["field_allowlist_count"], 3)
        self.assertTrue(result.summary["field_projection_applied"])
        self.assertEqual(result.summary["field_mappings_count"], 3)
        self.assertEqual(result.summary["field_mappings_applied"], 3)
        self.assertEqual(result.summary["field_coercions_applied"], 1)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_rejects_invalid_field_allowlist(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload={"data": {"items": [{"id": "asset-1"}]}},
                content=b'{"data":{"items":[{"id":"asset-1"}]}}',
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {
                                    "path": "/findings",
                                    "query_params": {},
                                },
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "response_handling": {
                                    "records_path": "data.items"
                                },
                                "normalization": {
                                    "mode": "records_contract_v1",
                                    "field_allowlist": "id",
                                },
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_request_configuration")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_rejects_missing_field_mapping_source_path(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload={"data": {"items": [{"id": "asset-1"}]}},
                content=b'{"data":{"items":[{"id":"asset-1"}]}}',
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {"path": "/findings", "query_params": {}},
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "response_handling": {"records_path": "data.items"},
                                "normalization": {
                                    "mode": "records_contract_v1",
                                    "field_mappings": [
                                        {
                                            "output_field": "asset_id",
                                            "source_path": "attributes.id",
                                        },
                                    ],
                                },
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_response_shape")
        self.assertEqual(exc.exception.details["source_path"], "attributes.id")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_rejects_invalid_field_coercion_value(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload={"data": {"items": [{"score": "not-a-number"}]}},
                content=b'{"data":{"items":[{"score":"not-a-number"}]}}',
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {"path": "/findings", "query_params": {}},
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "response_handling": {"records_path": "data.items"},
                                "normalization": {
                                    "mode": "records_contract_v1",
                                    "field_coercions": [
                                        {"field": "score", "coerce_to": "integer"},
                                    ],
                                },
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_response_shape")
        self.assertEqual(exc.exception.details["field"], "score")
        self.assertEqual(exc.exception.details["coerce_to"], "integer")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_execution_plan_rejects_missing_records_path(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload={"data": {"items": [{"title": "Nested"}]}},
                content=b'{"data":{"items":[{"title":"Nested"}]}}',
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_execution_plan(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "execution_plan": {
                        "contract_version": "generic_api.v1",
                        "execution_mode": "single_request",
                        "steps": [
                            {
                                "step_key": "get_1",
                                "step_type": "connector_get",
                                "request": {"path": "/findings", "query_params": {}},
                                "limits": {
                                    "timeout_seconds": 30,
                                    "max_response_bytes": 4096,
                                },
                                "response_handling": {"records_path": "data.missing"},
                                "output_alias": "get_1",
                            }
                        ],
                        "final_output_alias": "get_1",
                        "normalization": {"mode": "records_contract_v1"},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_response_shape")
        self.assertEqual(exc.exception.details["records_path"], "data.missing")

    @patch.dict(
        "os.environ",
        {"CONNECTOR_AUTH_PRIMARY": "super-secret-token"},
        clear=False,
    )
    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_resolves_bearer_token_from_worker_environment(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload=[{"title": "First"}],
                content=b'[{"title":"First"}]',
            )
        )

        execute_custom_api_get(
            {
                "base_url": "https://api.example.com",
                "request": {"path": "/findings", "query_params": {}},
                "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                "auth": {
                    "strategy": "static_bearer",
                    "secret_backend": "environment",
                    "secret_bindings": {"token": "CONNECTOR_AUTH_PRIMARY"},
                    "public_config": {},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(
            session.last_kwargs["headers"]["Authorization"],
            "Bearer super-secret-token",
        )

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_rejects_missing_local_secret_reference(
        self,
        _mock_getaddrinfo,
    ):
        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {
                        "strategy": "static_bearer",
                        "secret_backend": "environment",
                        "secret_bindings": {"token": "CONNECTOR_AUTH_MISSING"},
                        "public_config": {},
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
            )

        self.assertEqual(exc.exception.category, "invalid_request_configuration")
        self.assertEqual(exc.exception.details["binding"], "token")

    @patch.dict(
        "os.environ",
        {"CONNECTOR_AUTH_QUERY": "query-secret"},
        clear=False,
    )
    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_resolves_api_key_query_from_worker_environment(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload=[{"title": "First"}],
                content=b'[{"title":"First"}]',
            )
        )

        execute_custom_api_get(
            {
                "base_url": "https://api.example.com",
                "request": {"path": "/findings", "query_params": {"status": "open"}},
                "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                "auth": {
                    "strategy": "static_query",
                    "secret_backend": "environment",
                    "secret_bindings": {"secret": "CONNECTOR_AUTH_QUERY"},
                    "public_config": {"query_param_name": "api_key"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(
            session.last_kwargs["params"],
            {"status": "open", "api_key": "query-secret"},
        )

    @patch.dict(
        "os.environ",
        {"CONNECTOR_AUTH_PASSWORD": "password-secret"},
        clear=False,
    )
    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_resolves_basic_auth_from_worker_environment(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload=[{"title": "First"}],
                content=b'[{"title":"First"}]',
            )
        )

        execute_custom_api_get(
            {
                "base_url": "https://api.example.com",
                "request": {"path": "/findings", "query_params": {}},
                "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                "auth": {
                    "strategy": "basic_auth",
                    "secret_backend": "environment",
                    "secret_bindings": {"password": "CONNECTOR_AUTH_PASSWORD"},
                    "public_config": {"username": "api-user"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        expected_credentials = base64.b64encode(
            b"api-user:password-secret"
        ).decode("ascii")
        self.assertEqual(
            session.last_kwargs["headers"]["Authorization"],
            f"Basic {expected_credentials}",
        )

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_returns_normalized_records(self, _mock_getaddrinfo):
        session = _FakeSession(
            _FakeResponse(
                json_payload=[{"title": "First"}, {"title": "Second"}],
                content=b'[{"title":"First"},{"title":"Second"}]',
            )
        )

        result = execute_custom_api_get(
            {
                "base_url": "https://api.example.com",
                "request": {"path": "/findings", "query_params": {"status": "open"}},
                "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                "auth": {"mode": "none"},
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(len(result.records), 2)
        self.assertEqual(result.summary["records_count"], 2)
        self.assertEqual(session.last_kwargs["url"], "https://api.example.com/findings")
        self.assertEqual(session.last_kwargs["headers"]["Host"], "api.example.com")
        self.assertFalse(session.last_kwargs["allow_redirects"])

    def test_execute_custom_api_get_rejects_non_https_requests(self):
        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "http://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {"mode": "none"},
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
            )

        self.assertEqual(exc.exception.category, "invalid_request_configuration")

    def test_execute_custom_api_get_rejects_private_ip_hosts(self):
        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "https://127.0.0.1",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {"mode": "none"},
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
            )

        self.assertEqual(exc.exception.category, "blocked_destination")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_rejects_401_as_non_retryable_auth_failure(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                status_code=401,
                json_payload={"detail": "nope"},
                content=b'{"detail":"nope"}',
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {"mode": "none"},
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "source_authentication_failed")
        self.assertFalse(exc.exception.retryable)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_rejects_429_as_retryable_rate_limit(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                status_code=429,
                json_payload={"detail": "slow down"},
                content=b'{"detail":"slow down"}',
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {"mode": "none"},
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "source_rate_limited")
        self.assertTrue(exc.exception.retryable)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_rejects_non_json_content_type(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                headers={"Content-Type": "text/html"},
                json_payload="<html>nope</html>",
                content=b"<html>nope</html>",
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {"mode": "none"},
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_response_content_type")
        self.assertEqual(exc.exception.details["content_type"], "text/html")
        self.assertFalse(exc.exception.retryable)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_rejects_oversized_response(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                headers={
                    "Content-Type": "application/json",
                    "Content-Length": "9999",
                },
                json_payload={"detail": "too large"},
                content=b'{"detail":"too large"}',
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 128},
                    "auth": {"mode": "none"},
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "response_too_large")
        self.assertFalse(exc.exception.retryable)

    @patch.dict(
        "os.environ",
        {
            "CONNECTOR_AUTH_CLIENT_ID": "client-id",
            "CONNECTOR_AUTH_CLIENT_SECRET": "client-secret",
        },
        clear=False,
    )
    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_rejects_oauth_token_non_json_content_type(
        self,
        _mock_getaddrinfo,
    ):
        token_response = _FakeResponse(
            headers={"Content-Type": "text/html"},
            json_payload="<html>nope</html>",
            content=b"<html>nope</html>",
        )
        session = _SequenceSession([token_response])

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "step_key": "get_1",
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {
                        "strategy": "oauth2_client_credentials",
                        "secret_backend": "environment",
                        "secret_bindings": {
                            "client_id": "CONNECTOR_AUTH_CLIENT_ID",
                            "client_secret": "CONNECTOR_AUTH_CLIENT_SECRET",
                        },
                        "public_config": {
                            "token_url": "https://auth.example.com/oauth/token",
                        },
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_response_content_type")
        self.assertEqual(exc.exception.details["content_type"], "text/html")
        self.assertTrue(token_response.closed)
        self.assertTrue(session.calls[0]["stream"])

    @patch.dict(
        "os.environ",
        {
            "CONNECTOR_AUTH_CLIENT_ID": "client-id",
            "CONNECTOR_AUTH_CLIENT_SECRET": "client-secret",
        },
        clear=False,
    )
    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_rejects_oversized_oauth_token_response(
        self,
        _mock_getaddrinfo,
    ):
        token_response = _FakeResponse(
            headers={
                "Content-Type": "application/json",
                "Content-Length": str(MAX_OAUTH_TOKEN_RESPONSE_BYTES + 1),
            },
            json_payload={"access_token": "abc"},
            content=b'{"access_token":"abc"}',
        )
        session = _SequenceSession([token_response])

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "step_key": "get_1",
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {
                        "strategy": "oauth2_client_credentials",
                        "secret_backend": "environment",
                        "secret_bindings": {
                            "client_id": "CONNECTOR_AUTH_CLIENT_ID",
                            "client_secret": "CONNECTOR_AUTH_CLIENT_SECRET",
                        },
                        "public_config": {
                            "token_url": "https://auth.example.com/oauth/token",
                        },
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "response_too_large")
        self.assertTrue(token_response.closed)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_rejects_streamed_oversized_response_without_content_length(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                headers={"Content-Type": "application/json"},
                json_payload={"detail": "too large"},
                chunks=[b'{"detail":"', b"too large", b'","items":[1,2,3,4,5]}' ],
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 16},
                    "auth": {"mode": "none"},
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "response_too_large")
        self.assertFalse(exc.exception.retryable)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_rejects_invalid_content_length_header(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                headers={
                    "Content-Type": "application/json",
                    "Content-Length": "not-a-number",
                },
                json_payload={"detail": "example"},
                content=b'{"detail":"example"}',
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {"mode": "none"},
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_response_headers")
        self.assertFalse(exc.exception.retryable)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_rejects_invalid_json_body(
        self,
        _mock_getaddrinfo,
    ):
        session = _FakeSession(
            _FakeResponse(
                json_payload=None,
                json_exception=json.JSONDecodeError("bad json", "x", 0),
                content=b"{bad",
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {"mode": "none"},
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_response_json")
        self.assertFalse(exc.exception.retryable)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        side_effect=socket.gaierror(),
    )
    def test_execute_custom_api_get_rejects_unresolvable_host_as_retryable(
        self,
        _mock_getaddrinfo,
    ):
        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "https://api.example.com",
                    "request": {"path": "/findings", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                    "auth": {"mode": "none"},
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
            )

        self.assertEqual(exc.exception.category, "destination_resolution_failed")
        self.assertTrue(exc.exception.retryable)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_reports_each_step_pagination_terminal_reason(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"data": {"items": [{"id": "one"}]}},
                    content=b'{"data":{"items":[{"id":"one"}]}}',
                ),
                _FakeResponse(
                    json_payload={"data": {"items": []}},
                    content=b'{"data":{"items":[]}}',
                ),
            ]
        )

        result = execute_custom_api_linear_steps(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "connector_steps": [
                    {
                        "step_key": "get_1",
                        "step_type": "connector_get",
                        "request": {"path": "/findings", "query_params": {}},
                        "limits": {
                            "timeout_seconds": 30,
                            "max_response_bytes": 4096,
                        },
                        "pagination": {
                            "mode": "page_number",
                            "page_param": "page",
                            "start_page": 1,
                            "max_pages": 5,
                        },
                        "response_handling": {"records_path": "data.items"},
                        "normalization": {},
                        "output_alias": "get_1",
                    }
                ],
                "final_output_alias": "get_1",
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(
            result.summary["executed_steps"][0]["pagination"]["stopped_reason"],
            "empty_page",
        )

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_renders_get_to_post_context(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"id": 7, "title": "Example"},
                    content=b'{"id":7,"title":"Example"}',
                ),
                _FakeResponse(
                    json_payload=[{"title": "Created task", "body": "Posted"}],
                    content=b'[{"title":"Created task","body":"Posted"}]',
                ),
            ]
        )

        result = execute_custom_api_linear_steps(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "connector_steps": [
                    {
                        "step_key": "get_1",
                        "step_type": "connector_get",
                        "request": {"path": "/findings", "query_params": {"status": "open"}},
                        "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                        "output_alias": "get_1",
                    },
                    {
                        "step_key": "post_1",
                        "step_type": "connector_post",
                        "request": {
                            "path": "/follow-up",
                            "query_params": {"origin_id": "{{ get_1.first.id }}"},
                            "body_json": {
                                "finding_id": "{{ get_1.first.id }}",
                                "title": "{{ get_1.first.title }}",
                            },
                        },
                        "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                        "output_alias": "post_1",
                    },
                ],
                "final_output_alias": "post_1",
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(len(result.records), 1)
        self.assertEqual(result.summary["final_output_alias"], "post_1")
        self.assertEqual(result.summary["executed_steps"][1]["step_type"], "connector_post")
        self.assertEqual(session.calls[0]["method"], "GET")
        self.assertEqual(session.calls[1]["method"], "POST")
        self.assertEqual(session.calls[1]["params"]["origin_id"], 7)
        self.assertEqual(session.calls[1]["json"]["finding_id"], 7)
        self.assertEqual(session.calls[1]["json"]["title"], "Example")
        self.assertEqual(result.evidence["step_hashes"][1]["step_key"], "post_1")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_supports_single_post_first_chain(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload=[{"title": "Created task", "body": "Posted"}],
                    content=b'[{"title":"Created task","body":"Posted"}]',
                ),
            ]
        )

        result = execute_custom_api_linear_steps(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "connector_steps": [
                    {
                        "step_key": "post_1",
                        "step_type": "connector_post",
                        "request": {
                            "path": "/follow-up",
                            "query_params": {},
                            "body_json": {
                                "finding_id": 7,
                                "title": "Created task",
                            },
                        },
                        "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                        "output_alias": "post_1",
                    },
                ],
                "final_output_alias": "post_1",
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(len(result.records), 1)
        self.assertEqual(result.summary["final_output_alias"], "post_1")
        self.assertEqual(result.summary["executed_steps"][0]["step_type"], "connector_post")
        self.assertEqual(session.calls[0]["method"], "POST")
        self.assertEqual(session.calls[0]["json"]["finding_id"], 7)
        self.assertEqual(result.evidence["step_hashes"][0]["step_key"], "post_1")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_supports_post_to_get_chain(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"id": 7, "status": "open"},
                    content=b'{"id":7,"status":"open"}',
                ),
                _FakeResponse(
                    json_payload=[{"title": "Follow-up task", "body": "Fetched after POST"}],
                    content=b'[{"title":"Follow-up task","body":"Fetched after POST"}]',
                ),
            ]
        )

        result = execute_custom_api_linear_steps(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "connector_steps": [
                    {
                        "step_key": "post_1",
                        "step_type": "connector_post",
                        "request": {
                            "path": "/seed",
                            "query_params": {},
                            "body_json": {"tenant_id": 7},
                        },
                        "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                        "output_alias": "post_1",
                    },
                    {
                        "step_key": "get_2",
                        "step_type": "connector_get",
                        "request": {
                            "path": "/seed/{{ post_1.first.id }}",
                            "query_params": {"status": "{{ post_1.first.status }}"},
                        },
                        "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                        "output_alias": "get_2",
                    },
                ],
                "final_output_alias": "get_2",
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(len(result.records), 1)
        self.assertEqual(result.summary["final_output_alias"], "get_2")
        self.assertEqual(result.summary["executed_steps"][0]["step_type"], "connector_post")
        self.assertEqual(result.summary["executed_steps"][1]["step_type"], "connector_get")
        self.assertEqual(session.calls[0]["method"], "POST")
        self.assertEqual(session.calls[1]["method"], "GET")
        self.assertEqual(session.calls[1]["url"], "https://api.example.com/seed/7")
        self.assertEqual(session.calls[1]["params"]["status"], "open")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_supports_four_step_mixed_chain(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"id": 7, "status": "open"},
                    content=b'{"id":7,"status":"open"}',
                ),
                _FakeResponse(
                    json_payload={"asset_id": "asset-9"},
                    content=b'{"asset_id":"asset-9"}',
                ),
                _FakeResponse(
                    json_payload={"id": 12},
                    content=b'{"id":12}',
                ),
                _FakeResponse(
                    json_payload=[{"title": "Escalated task", "body": "Mixed four-step chain"}],
                    content=b'[{"title":"Escalated task","body":"Mixed four-step chain"}]',
                ),
            ]
        )

        result = execute_custom_api_linear_steps(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "connector_steps": [
                    {
                        "step_key": "post_1",
                        "step_type": "connector_post",
                        "request": {
                            "path": "/seed",
                            "query_params": {},
                            "body_json": {"tenant_id": 7},
                        },
                        "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                        "output_alias": "post_1",
                    },
                    {
                        "step_key": "get_2",
                        "step_type": "connector_get",
                        "request": {
                            "path": "/seed/{{ post_1.first.id }}",
                            "query_params": {"status": "{{ post_1.first.status }}"},
                        },
                        "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                        "output_alias": "get_2",
                    },
                    {
                        "step_key": "post_3",
                        "step_type": "connector_post",
                        "request": {
                            "path": "/enrich",
                            "query_params": {},
                            "body_json": {"asset_id": "{{ get_2.first.asset_id }}"},
                        },
                        "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                        "output_alias": "post_3",
                    },
                    {
                        "step_key": "get_4",
                        "step_type": "connector_get",
                        "request": {
                            "path": "/final/{{ post_3.first.id }}",
                            "query_params": {},
                        },
                        "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                        "output_alias": "get_4",
                    },
                ],
                "final_output_alias": "get_4",
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(len(result.records), 1)
        self.assertEqual(result.summary["final_output_alias"], "get_4")
        self.assertEqual(len(result.summary["executed_steps"]), 4)
        self.assertEqual(result.summary["executed_steps"][1]["step_type"], "connector_get")
        self.assertEqual(result.summary["executed_steps"][2]["step_type"], "connector_post")
        self.assertEqual(result.summary["executed_steps"][3]["step_type"], "connector_get")
        self.assertEqual(session.calls[1]["url"], "https://api.example.com/seed/7")
        self.assertEqual(session.calls[2]["json"]["asset_id"], "asset-9")
        self.assertEqual(session.calls[3]["url"], "https://api.example.com/final/12")
        self.assertEqual(result.evidence["step_hashes"][3]["step_key"], "get_4")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_supports_per_record_iteration(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"items": [{"id": 7}, {"id": 9}]},
                    content=b'{"items":[{"id":7},{"id":9}]}',
                ),
                _FakeResponse(
                    json_payload={"items": [{"title": "Created 7"}]},
                    content=b'{"items":[{"title":"Created 7"}]}',
                ),
                _FakeResponse(
                    json_payload={"items": [{"title": "Created 9"}]},
                    content=b'{"items":[{"title":"Created 9"}]}',
                ),
            ]
        )

        result = execute_custom_api_linear_steps(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "connector_steps": [
                    {
                        "step_key": "get_1",
                        "step_type": "connector_get",
                        "request": {"path": "/findings", "query_params": {}},
                        "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                        "response_handling": {"records_path": "items"},
                        "output_alias": "get_1",
                    },
                    {
                        "step_key": "post_1",
                        "step_type": "connector_post",
                        "request": {
                            "path": "/follow-up",
                            "query_params": {"origin_id": "{{ record.id }}"},
                            "body_json": {"finding_id": "{{ record.id }}"},
                        },
                        "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                        "iteration": {
                            "mode": "for_each_record",
                            "records_source": "get_1.records",
                        },
                        "response_handling": {"records_path": "items"},
                        "output_alias": "post_1",
                    },
                ],
                "final_output_alias": "post_1",
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(len(result.records), 2)
        self.assertEqual(session.calls[1]["params"]["origin_id"], 7)
        self.assertEqual(session.calls[1]["json"]["finding_id"], 7)
        self.assertEqual(session.calls[2]["params"]["origin_id"], 9)
        self.assertEqual(session.calls[2]["json"]["finding_id"], 9)
        self.assertEqual(
            result.summary["executed_steps"][1]["records_count"],
            2,
        )
        self.assertEqual(
            result.summary["executed_steps"][1]["http_status"],
            200,
        )

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_linear_plan_supports_first_step_continuation_and_iterated_pagination(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={
                        "result": [
                            {"id": "zone-1", "name": "example.com", "account": "omit"},
                            {"id": "zone-2", "name": "example.net", "account": "omit"},
                        ]
                    },
                    content=(
                        b'{"result":[{"id":"zone-1","name":"example.com","account":"omit"},'
                        b'{"id":"zone-2","name":"example.net","account":"omit"}]}'
                    ),
                ),
                _FakeResponse(
                    json_payload={
                        "result": [
                            {
                                "id": "record-1",
                                "name": "origin.example.com",
                                "content": "192.0.2.10",
                            }
                        ]
                    },
                    content=(
                        b'{"result":[{"id":"record-1","name":"origin.example.com",'
                        b'"content":"192.0.2.10"}]}'
                    ),
                ),
                _FakeResponse(
                    json_payload={"result": []},
                    content=b'{"result":[]}',
                ),
                _FakeResponse(
                    json_payload={
                        "result": [
                            {
                                "id": "record-2",
                                "name": "origin.example.net",
                                "content": "192.0.2.20",
                            }
                        ]
                    },
                    content=(
                        b'{"result":[{"id":"record-2","name":"origin.example.net",'
                        b'"content":"192.0.2.20"}]}'
                    ),
                ),
                _FakeResponse(
                    json_payload={"result": []},
                    content=b'{"result":[]}',
                ),
            ]
        )

        result = execute_custom_api_execution_plan(
            {
                "base_url": "https://api.example.com",
                "auth": {"mode": "none"},
                "execution_plan": {
                    "contract_version": "generic_api.v1",
                    "execution_mode": "linear_steps",
                    "steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {
                                "path": "/zones",
                                "query_params": {"per_page": 50},
                            },
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "pagination": {
                                "mode": "page_number",
                                "page_param": "page",
                                "start_page": 1,
                                "max_pages": 1,
                                "continuation": {
                                    "enabled": True,
                                    "max_partitions": 20,
                                },
                            },
                            "response_handling": {"records_path": "result"},
                            "normalization": {
                                "mode": "records_contract_v1",
                                "field_allowlist": ["id", "name"],
                            },
                            "output_alias": "get_1",
                        },
                        {
                            "step_key": "get_2",
                            "step_type": "connector_get",
                            "request": {
                                "path": "/zones/{{ record.id }}/dns_records",
                                "query_params": {"per_page": 100},
                            },
                            "limits": {
                                "timeout_seconds": 30,
                                "max_response_bytes": 4096,
                            },
                            "pagination": {
                                "mode": "page_number",
                                "page_param": "page",
                                "start_page": 1,
                                "max_pages": 2,
                            },
                            "iteration": {
                                "mode": "for_each_record",
                                "records_source": "get_1.records",
                                "preserved_parent_fields": ["id", "name"],
                            },
                            "response_handling": {"records_path": "result"},
                            "normalization": {
                                "mode": "records_contract_v1",
                                "field_allowlist": ["id", "name"],
                            },
                            "output_alias": "get_2",
                        },
                    ],
                    "final_output_alias": "get_2",
                    "normalization": {"mode": "records_contract_v1"},
                },
            },
            connect_timeout_seconds=5,
            read_timeout_seconds=30,
            session=session,
        )

        self.assertEqual(
            result.records,
            [
                {
                    "id": "record-1",
                    "name": "origin.example.com",
                    "parent_context": {
                        "id": "zone-1",
                        "name": "example.com",
                    },
                },
                {
                    "id": "record-2",
                    "name": "origin.example.net",
                    "parent_context": {
                        "id": "zone-2",
                        "name": "example.net",
                    },
                },
            ],
        )
        self.assertNotIn("content", result.records[0])
        self.assertEqual(
            result.summary["executed_steps"][0]["pagination"]["continuation"],
            {
                "request_step_key": "get_1",
                "mode": "page_number",
                "has_more": True,
                "resume_value": 2,
            },
        )
        self.assertEqual(
            result.summary["executed_steps"][1]["pagination"]["stopped_reason"],
            "iterated_pages_complete",
        )
        self.assertEqual(
            result.summary["executed_steps"][1]["iteration"]["requests_executed"],
            4,
        )
        self.assertEqual(
            [call["params"]["page"] for call in session.calls],
            [1, 1, 2, 1, 2],
        )

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_rejects_iteration_over_record_cap(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={
                        "items": [
                            {"id": index}
                            for index in range(MAX_ITERATION_SOURCE_RECORDS_PER_STEP + 1)
                        ]
                    },
                    content=json.dumps(
                        {
                            "items": [
                                {"id": index}
                                for index in range(MAX_ITERATION_SOURCE_RECORDS_PER_STEP + 1)
                            ]
                        }
                    ).encode("utf-8"),
                )
            ]
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_linear_steps(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "connector_steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "response_handling": {"records_path": "items"},
                            "output_alias": "get_1",
                        },
                        {
                            "step_key": "post_1",
                            "step_type": "connector_post",
                            "request": {
                                "path": "/follow-up",
                                "query_params": {},
                                "body_json": {"finding_id": "{{ record.id }}"},
                            },
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "iteration": {
                                "mode": "for_each_record",
                                "records_source": "get_1.records",
                            },
                            "response_handling": {"records_path": "items"},
                            "output_alias": "post_1",
                        },
                    ],
                    "final_output_alias": "post_1",
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_request_configuration")
        self.assertEqual(len(session.calls), 1)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_rejects_iteration_aggregate_record_overflow(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"items": [{"id": 7}, {"id": 9}]},
                    content=b'{"items":[{"id":7},{"id":9}]}',
                ),
                _FakeResponse(
                    json_payload={
                        "items": [{"title": f"Created {index}"} for index in range(300)]
                    },
                    content=json.dumps(
                        {"items": [{"title": f"Created {index}"} for index in range(300)]}
                    ).encode("utf-8"),
                ),
                _FakeResponse(
                    json_payload={
                        "items": [{"title": f"Created {index}"} for index in range(300, 600)]
                    },
                    content=json.dumps(
                        {
                            "items": [
                                {"title": f"Created {index}"}
                                for index in range(300, 600)
                            ]
                        }
                    ).encode("utf-8"),
                ),
            ]
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_linear_steps(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "connector_steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 200000},
                            "response_handling": {"records_path": "items"},
                            "output_alias": "get_1",
                        },
                        {
                            "step_key": "post_1",
                            "step_type": "connector_post",
                            "request": {
                                "path": "/follow-up",
                                "query_params": {"origin_id": "{{ record.id }}"},
                                "body_json": {"finding_id": "{{ record.id }}"},
                            },
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 200000},
                            "iteration": {
                                "mode": "for_each_record",
                                "records_source": "get_1.records",
                            },
                            "response_handling": {"records_path": "items"},
                            "output_alias": "post_1",
                        },
                    ],
                    "final_output_alias": "post_1",
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "response_limit_exceeded")
        self.assertEqual(exc.exception.details["max_records"], MAX_OUTPUT_RECORDS_PER_STEP)
        self.assertEqual(exc.exception.details["stage"], "iteration_aggregate")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_get_rejects_child_record_expansion_overflow(
        self,
        _mock_getaddrinfo,
    ):
        child_records = [{"id": index} for index in range(MAX_OUTPUT_RECORDS_PER_STEP + 1)]
        session = _FakeSession(
            _FakeResponse(
                json_payload=[{"parent_id": "asset-1", "children": child_records}],
                content=json.dumps(
                    [{"parent_id": "asset-1", "children": child_records}]
                ).encode("utf-8"),
            )
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_get(
                {
                    "base_url": "https://api.example.com",
                    "request": {"path": "/assets", "query_params": {}},
                    "limits": {"timeout_seconds": 30, "max_response_bytes": 200000},
                    "response_handling": {
                        "child_records_path": "children",
                        "preserved_parent_fields": ["parent_id"],
                    },
                    "normalization": {"mode": "records_contract_v1"},
                    "auth": {"mode": "none"},
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "response_limit_exceeded")
        self.assertEqual(exc.exception.details["max_records"], MAX_OUTPUT_RECORDS_PER_STEP)
        self.assertEqual(exc.exception.details["stage"], "child_record_expansion")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_rejects_absolute_rendered_request_path(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"next_url": "https://evil.example.com/final/12"},
                    content=b'{"next_url":"https://evil.example.com/final/12"}',
                )
            ]
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_linear_steps(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "connector_steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/seed", "query_params": {}},
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "get_1",
                        },
                        {
                            "step_key": "get_2",
                            "step_type": "connector_get",
                            "request": {
                                "path": "{{ get_1.first.next_url }}",
                                "query_params": {},
                            },
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "get_2",
                        },
                    ],
                    "final_output_alias": "get_2",
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_request_configuration")
        self.assertEqual(len(session.calls), 1)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_rejects_missing_context_reference(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"id": 7},
                    content=b'{"id":7}',
                )
            ]
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_linear_steps(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "connector_steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "get_1",
                        },
                        {
                            "step_key": "post_1",
                            "step_type": "connector_post",
                            "request": {
                                "path": "/follow-up/{{ get_1.first.missing }}",
                                "query_params": {},
                                "body_json": {},
                            },
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "post_1",
                        },
                    ],
                    "final_output_alias": "post_1",
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_request_configuration")

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_rejects_post_401_as_non_retryable(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"id": 7, "title": "Example"},
                    content=b'{"id":7,"title":"Example"}',
                ),
                _FakeResponse(
                    status_code=401,
                    json_payload={"detail": "nope"},
                    content=b'{"detail":"nope"}',
                ),
            ]
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_linear_steps(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "connector_steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "get_1",
                        },
                        {
                            "step_key": "post_1",
                            "step_type": "connector_post",
                            "request": {
                                "path": "/follow-up",
                                "query_params": {},
                                "body_json": {"finding_id": "{{ get_1.first.id }}"},
                            },
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "post_1",
                        },
                    ],
                    "final_output_alias": "post_1",
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "source_authentication_failed")
        self.assertFalse(exc.exception.retryable)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_rejects_post_429_as_retryable(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"id": 7, "title": "Example"},
                    content=b'{"id":7,"title":"Example"}',
                ),
                _FakeResponse(
                    status_code=429,
                    json_payload={"detail": "slow down"},
                    content=b'{"detail":"slow down"}',
                ),
            ]
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_linear_steps(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "connector_steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "get_1",
                        },
                        {
                            "step_key": "post_1",
                            "step_type": "connector_post",
                            "request": {
                                "path": "/follow-up",
                                "query_params": {},
                                "body_json": {"finding_id": "{{ get_1.first.id }}"},
                            },
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "post_1",
                        },
                    ],
                    "final_output_alias": "post_1",
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "source_rate_limited")
        self.assertTrue(exc.exception.retryable)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_rejects_post_non_json_content_type(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"id": 7, "title": "Example"},
                    content=b'{"id":7,"title":"Example"}',
                ),
                _FakeResponse(
                    headers={"Content-Type": "text/html"},
                    json_payload="<html>nope</html>",
                    content=b"<html>nope</html>",
                ),
            ]
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_linear_steps(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "connector_steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "get_1",
                        },
                        {
                            "step_key": "post_1",
                            "step_type": "connector_post",
                            "request": {
                                "path": "/follow-up",
                                "query_params": {},
                                "body_json": {"finding_id": "{{ get_1.first.id }}"},
                            },
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "post_1",
                        },
                    ],
                    "final_output_alias": "post_1",
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "invalid_response_content_type")
        self.assertEqual(exc.exception.details["content_type"], "text/html")
        self.assertFalse(exc.exception.retryable)

    @patch(
        "connectors.custom_api.socket.getaddrinfo",
        return_value=[(None, None, None, None, ("8.8.8.8", 443))],
    )
    def test_execute_custom_api_linear_steps_rejects_post_oversized_response(
        self,
        _mock_getaddrinfo,
    ):
        session = _SequenceSession(
            [
                _FakeResponse(
                    json_payload={"id": 7, "title": "Example"},
                    content=b'{"id":7,"title":"Example"}',
                ),
                _FakeResponse(
                    headers={
                        "Content-Type": "application/json",
                        "Content-Length": "9999",
                    },
                    json_payload={"detail": "too large"},
                    content=b'{"detail":"too large"}',
                ),
            ]
        )

        with self.assertRaises(WorkerExecutionError) as exc:
            execute_custom_api_linear_steps(
                {
                    "base_url": "https://api.example.com",
                    "auth": {"mode": "none"},
                    "connector_steps": [
                        {
                            "step_key": "get_1",
                            "step_type": "connector_get",
                            "request": {"path": "/findings", "query_params": {}},
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 4096},
                            "output_alias": "get_1",
                        },
                        {
                            "step_key": "post_1",
                            "step_type": "connector_post",
                            "request": {
                                "path": "/follow-up",
                                "query_params": {},
                                "body_json": {"finding_id": "{{ get_1.first.id }}"},
                            },
                            "limits": {"timeout_seconds": 30, "max_response_bytes": 128},
                            "output_alias": "post_1",
                        },
                    ],
                    "final_output_alias": "post_1",
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
                session=session,
            )

        self.assertEqual(exc.exception.category, "response_too_large")
        self.assertFalse(exc.exception.retryable)

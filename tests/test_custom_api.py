from __future__ import annotations

import json
import socket
from unittest import TestCase
from unittest.mock import patch

from connectors.custom_api import (
    WorkerExecutionError,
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
        json_exception: Exception | None = None,
    ) -> None:
        self.status_code = status_code
        self.headers = headers or {"Content-Type": "application/json"}
        self._json_payload = json_payload
        self.content = content or b"{}"
        self._json_exception = json_exception

    def json(self):
        if self._json_exception is not None:
            raise self._json_exception
        return self._json_payload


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
                    "mode": "bearer_token",
                    "secret_backend": "environment",
                    "reference_key": "CONNECTOR_AUTH_PRIMARY",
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
                        "mode": "bearer_token",
                        "secret_backend": "environment",
                        "reference_key": "CONNECTOR_AUTH_MISSING",
                    },
                },
                connect_timeout_seconds=5,
                read_timeout_seconds=30,
            )

        self.assertEqual(exc.exception.category, "invalid_request_configuration")
        self.assertEqual(
            exc.exception.details["reference_key"],
            "CONNECTOR_AUTH_MISSING",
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

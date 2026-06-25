from __future__ import annotations

import base64
import json
import socket
from unittest import TestCase
from unittest.mock import patch

from connectors.custom_api import (
    WorkerExecutionError,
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
        self.assertEqual(result.summary["field_mappings_count"], 3)
        self.assertEqual(result.summary["field_mappings_applied"], 3)
        self.assertEqual(result.summary["field_coercions_applied"], 1)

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
                    "mode": "api_key_query",
                    "secret_backend": "environment",
                    "reference_key": "CONNECTOR_AUTH_QUERY",
                    "query_param_name": "api_key",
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
                    "mode": "basic_auth",
                    "secret_backend": "environment",
                    "reference_key": "CONNECTOR_AUTH_PASSWORD",
                    "username": "api-user",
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

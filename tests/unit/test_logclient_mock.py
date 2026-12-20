# encoding: utf-8
"""Demo unit tests proving the responses-based mock infrastructure works.

These tests must NOT touch the network. They run as part of `pytest tests/unit`
in CI, with no SLS env vars configured.
"""

from __future__ import absolute_import

import json
import re

import pytest
import responses

from aliyun.log import (
    DeleteLogsV2Request,
    GetLogsRequest,
    LogClient,
    LogException,
    LogItem,
    PutLogsRequest,
    UpdateLogsRequest,
)

from tests._helpers.fakes import error_response, make_client, mock_sls_response


class _SizedBody(object):
    def __init__(self, size):
        self.size = size

    def __len__(self):
        return self.size


class _SizedLogGroup(object):
    def __init__(self, size):
        self.size = size

    def SerializeToString(self):
        return _SizedBody(self.size)


def _put_empty_log_group(monkeypatch, size):
    import aliyun.log.logclient as logclient_module

    monkeypatch.setattr(logclient_module, "LogGroup", lambda: _SizedLogGroup(size))
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")
    monkeypatch.setattr(
        client,
        "_send",
        lambda *args, **kwargs: (b"", {"x-log-requestid": "mock-request-id"}),
    )
    request = PutLogsRequest(
        "mock-proj", "store-1", "topic", "src", [], compress=False
    )
    return client.put_logs(request)


def test_put_logs_accepts_30_mb_raw_body(monkeypatch):
    _put_empty_log_group(monkeypatch, 30 * 1024 * 1024)


def test_put_logs_rejects_raw_body_larger_than_30_mb(monkeypatch):
    with pytest.raises(LogException) as excinfo:
        _put_empty_log_group(monkeypatch, 30 * 1024 * 1024 + 1)

    assert excinfo.value.get_error_code() == "InvalidLogSize"
    assert "30 MB" in excinfo.value.get_error_message()


@pytest.mark.parametrize("method", ["get_log", "get_log_all", "get_log_all_v2"])
@responses.activate
def test_relative_log_window_stays_fixed_across_pages(monkeypatch, method):
    from datetime import datetime

    import dateparser

    # Advance the clock by a second after each HTTP request.
    def parse_relative(text):
        now = 1700000000 + len(responses.calls)
        return datetime.fromtimestamp(now - {"1 hour ago": 3600, "now": 0}[text])

    monkeypatch.setattr(dateparser, "parse", parse_relative)
    for rows in ([{"__time__": "1699999999", "__source__": "src1"}], []):
        mock_sls_response(
            responses,
            "POST",
            r"https?://mock-proj\.cn-mock\.example\.com.*?/logstores/store-1/logs.*",
            body={"meta": {"count": len(rows), "progress": "Complete"}, "data": rows},
        )

    client = make_client()
    args = ("mock-proj", "store-1", "1 hour ago", "now")
    if method == "get_log":
        client.get_log(*args, size=-1)
    else:
        list(getattr(client, method)(*args))

    pages = [json.loads(call.request.body) for call in responses.calls]
    assert [(p["from"], p["to"], p["offset"]) for p in pages] == [
        (1699996400, 1700000000, 0),
        (1699996400, 1700000000, 1),
    ]


@responses.activate
def test_get_logs_returns_parsed():
    """GET /logs response is parsed into a GetLogsResponse with logs."""
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")

    body = {
        "meta": {
            "count": 1,
            "progress": "Complete",
            "processedRows": 1,
            "elapsedMillisecond": 1,
            "hasSQL": False,
            "whereQuery": "",
            "aggQuery": "",
            "cpuSec": 0,
            "cpuCores": 0,
            "keys": ["k"],
            "terms": [],
            "marker": "",
            "mode": 0,
            "phraseQueryInfo": {"scanAll": False, "beginOffset": 0, "endOffset": 0},
            "shard": -1,
            "scanBytes": 0,
            "isAccurate": False,
            "limited": 0,
            "telementryType": "",
        },
        "data": [
            {"__time__": "1700000000", "__source__": "src1", "k": "v"},
        ],
    }

    mock_sls_response(
        responses,
        "POST",
        re.compile(r"https?://mock-proj\.cn-mock\.example\.com.*?/logstores/store-1/logs.*"),
        status=200,
        body=body,
    )

    req = GetLogsRequest(
        project="mock-proj",
        logstore="store-1",
        fromTime=1700000000,
        toTime=1700000100,
        query="*",
    )
    resp = client.get_logs(req)
    assert resp.get_count() == 1
    log = resp.get_logs()[0]
    assert log.contents.get("k") == "v"
    assert log.source == "src1"


@responses.activate
def test_put_logs_signs_request():
    """PutLogs sends a protobuf body and the SLS auth header is set."""
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")

    captured = {}

    def request_callback(request):
        captured["headers"] = dict(request.headers)
        captured["body"] = request.body
        return (200, {"x-log-requestid": "mock-request-id"}, "")

    responses.add_callback(
        responses.POST,
        re.compile(r"https?://mock-proj\.cn-mock\.example\.com.*?/logstores/store-1/shards/lb"),
        callback=request_callback,
    )

    item = LogItem(timestamp=1700000000, contents=[("k", "v")])
    client.put_logs(PutLogsRequest("mock-proj", "store-1", "topic", "src", [item]))

    headers = captured["headers"]
    # Authorization header is what SLS uses for AuthV1; AuthV4 sets x-acs-content-sha256.
    has_auth = "Authorization" in headers or "authorization" in headers
    assert has_auth, "expected an Authorization header on the signed request"
    # Body is protobuf -- header should declare it.
    assert headers.get("Content-Type") == "application/x-protobuf"
    # Body must be non-empty bytes.
    assert captured["body"]


@responses.activate
def test_error_response_raises_logexception():
    """A 400 with the SLS error envelope is converted to LogException with the right errorCode."""
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")

    mock_sls_response(
        responses,
        "POST",
        re.compile(r"https?://mock-proj\.cn-mock\.example\.com.*?/logstores/store-1/logs.*"),
        status=400,
        body=error_response("ParameterInvalid", "bad query"),
    )

    req = GetLogsRequest(
        project="mock-proj",
        logstore="store-1",
        fromTime=1700000000,
        toTime=1700000100,
        query="*",
    )
    with pytest.raises(LogException) as excinfo:
        client.get_logs(req)
    assert excinfo.value.get_error_code() == "ParameterInvalid"


@responses.activate
def test_delete_logs_v2_posts_backend_body_and_parses_affected_rows():
    """DeleteLogsV2 posts to /deletelogs and parses affected_rows."""
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")

    captured = {}

    def request_callback(request):
        captured["headers"] = dict(request.headers)
        captured["body"] = json.loads(request.body.decode("utf-8"))
        return (
            200,
            {
                "x-log-requestid": "mock-request-id",
                "Content-Type": "application/json",
            },
            json.dumps({"affected_rows": 3}),
        )

    responses.add_callback(
        responses.POST,
        re.compile(r"https?://mock-proj\.cn-mock\.example\.com.*?/logstores/store-1/deletelogs$"),
        callback=request_callback,
    )

    req = DeleteLogsV2Request(
        project="mock-proj",
        logstore="store-1",
        fromTime=1700000000,
        toTime=1700000100,
        query="level:error",
        rowId="row-1",
    )
    resp = client.delete_logs_v2(req)

    assert captured["headers"].get("Content-Type") == "application/json"
    assert captured["body"] == {
        "from": 1700000000,
        "to": 1700000100,
        "query": "level:error",
        "rowId": "row-1",
    }
    assert resp.get_affected_rows() == 3
    assert resp.affected_rows == 3


@responses.activate
def test_delete_logs_v2_accepts_documented_keyword_arguments():
    """DeleteLogsV2 supports the documented project/logstore/rowid call shape."""
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")

    captured = {}

    def request_callback(request):
        captured["body"] = json.loads(request.body.decode("utf-8"))
        return (
            200,
            {
                "x-log-requestid": "mock-request-id",
                "Content-Type": "application/json",
            },
            json.dumps({"affected_rows": 1}),
        )

    responses.add_callback(
        responses.POST,
        re.compile(r"https?://mock-proj\.cn-mock\.example\.com.*?/logstores/store-1/deletelogs$"),
        callback=request_callback,
    )

    resp = client.delete_logs_v2(
        project="mock-proj",
        logstore="store-1",
        rowid="row-1",
    )

    assert captured["body"] == {"rowId": "row-1"}
    assert resp.affected_rows == 1


@responses.activate
def test_update_logs_posts_backend_body_and_parses_affected_rows():
    """UpdateLogs posts to /updatelogs and leaves data as a string."""
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")

    captured = {}

    def request_callback(request):
        captured["body"] = json.loads(request.body.decode("utf-8"))
        return (
            200,
            {
                "x-log-requestid": "mock-request-id",
                "Content-Type": "application/json",
            },
            json.dumps({"affected_rows": 2}),
        )

    responses.add_callback(
        responses.POST,
        re.compile(r"https?://mock-proj\.cn-mock\.example\.com.*?/logstores/store-1/updatelogs$"),
        callback=request_callback,
    )

    data = '{"level":"warning"}'
    req = UpdateLogsRequest(
        project="mock-proj",
        logstore="store-1",
        fromTime=1700000000,
        toTime=1700000100,
        query="level:error",
        rowId="row-1",
        updateMode="replace",
        data=data,
    )
    resp = client.update_logs(req)

    assert captured["body"] == {
        "from": 1700000000,
        "to": 1700000100,
        "query": "level:error",
        "rowId": "row-1",
        "updateMode": "replace",
        "data": data,
    }
    assert resp.get_affected_rows() == 2


@responses.activate
def test_update_logs_accepts_documented_log_item_keyword_arguments():
    """UpdateLogs supports the documented LogItem keyword call shape."""
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")

    captured = {}

    def request_callback(request):
        captured["body"] = json.loads(request.body.decode("utf-8"))
        return (
            200,
            {
                "x-log-requestid": "mock-request-id",
                "Content-Type": "application/json",
            },
            json.dumps({"affected_rows": 1}),
        )

    responses.add_callback(
        responses.POST,
        re.compile(r"https?://mock-proj\.cn-mock\.example\.com.*?/logstores/store-1/updatelogs$"),
        callback=request_callback,
    )

    resp = client.update_logs(
        project="mock-proj",
        logstore="store-1",
        rowid="row-1",
        log_item=LogItem(contents=[("status", "REFUNDED")]),
    )

    assert captured["body"] == {
        "rowId": "row-1",
        "data": '{"status": "REFUNDED"}',
    }
    assert resp.affected_rows == 1


@responses.activate
def test_update_logs_accepts_documented_dict_keyword_arguments():
    """UpdateLogs supports dict log_item and row_id aliases from the docs."""
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")

    captured = {}

    def request_callback(request):
        captured["body"] = json.loads(request.body.decode("utf-8"))
        return (
            200,
            {
                "x-log-requestid": "mock-request-id",
                "Content-Type": "application/json",
            },
            json.dumps({"affected_rows": 2}),
        )

    responses.add_callback(
        responses.POST,
        re.compile(r"https?://mock-proj\.cn-mock\.example\.com.*?/logstores/store-1/updatelogs$"),
        callback=request_callback,
    )

    resp = client.update_logs(
        project="mock-proj",
        logstore="store-1",
        from_time=1700000000,
        to_time=1700000100,
        query='order_id: 12345 and status: "PENDING"',
        row_id="",
        log_item={"status": "REFUNDED", "refund_at": "2026-05-25T10:00:00Z"},
    )

    assert captured["body"] == {
        "from": 1700000000,
        "to": 1700000100,
        "query": 'order_id: 12345 and status: "PENDING"',
        "rowId": "",
        "data": '{"status": "REFUNDED", "refund_at": "2026-05-25T10:00:00Z"}',
    }
    assert resp.affected_rows == 2


@responses.activate
def test_update_logs_error_response_raises_logexception():
    """A server error envelope from UpdateLogs is converted to LogException."""
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")

    mock_sls_response(
        responses,
        "POST",
        re.compile(r"https?://mock-proj\.cn-mock\.example\.com.*?/logstores/store-1/updatelogs$"),
        status=400,
        body=error_response("ParameterInvalid", "bad update request"),
    )

    req = UpdateLogsRequest(
        project="mock-proj",
        logstore="store-1",
        fromTime=1700000000,
        toTime=1700000100,
        query="*",
    )
    with pytest.raises(LogException) as excinfo:
        client.update_logs(req)
    assert excinfo.value.get_error_code() == "ParameterInvalid"


@responses.activate
def test_create_logstore_supports_enable_modify():
    """CreateLogstore includes enableModify when requested by docs."""
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")

    captured = {}

    def request_callback(request):
        captured["body"] = json.loads(request.body.decode("utf-8"))
        return (
            200,
            {
                "x-log-requestid": "mock-request-id",
                "Content-Type": "application/json",
            },
            "{}",
        )

    responses.add_callback(
        responses.POST,
        re.compile(r"https?://mock-proj\.cn-mock\.example\.com.*?/logstores$"),
        callback=request_callback,
    )

    client.create_logstore(
        project_name="mock-proj",
        logstore_name="store-1",
        ttl=30,
        shard_count=1,
        enable_modify=True,
    )

    assert captured["body"]["enableModify"] is True


@responses.activate
def test_enable_logstore_modify_sends_dedicated_request():
    client = make_client(endpoint="cn-mock.example.com", project="mock-proj")

    captured = {}

    def request_callback(request):
        captured["body"] = json.loads(request.body.decode("utf-8"))
        captured["headers"] = request.headers
        return (
            200,
            {"x-log-requestid": "mock-request-id"},
            "{}",
        )

    responses.add_callback(
        responses.PUT,
        re.compile(
            r"https?://mock-proj\.cn-mock\.example\.com.*?"
            r"/logstores/store-1/modification$"
        ),
        callback=request_callback,
    )

    response = client.enable_logstore_modify("mock-proj", "store-1")

    assert captured["body"] == {"enabled": True}
    assert captured["headers"]["Content-Type"] == "application/json"
    assert int(captured["headers"]["x-log-bodyrawsize"]) == len(
        json.dumps({"enabled": True}).encode("utf-8")
    )
    assert response.get_request_id() == "mock-request-id"


def test_get_logstore_response_exposes_enable_modify():
    from aliyun.log.logstore_config_response import GetLogStoreResponse

    body = {
        "logstoreName": "store-1",
        "ttl": 30,
        "shardCount": 1,
        "enable_tracking": False,
        "appendMeta": False,
        "autoSplit": True,
        "maxSplitShard": 64,
        "enableModify": True,
    }

    response = GetLogStoreResponse(body, {})

    assert response.enable_modify is True
    assert response.get_enable_modify() is True

    body.pop("enableModify")
    assert GetLogStoreResponse(body, {}).get_enable_modify() is False

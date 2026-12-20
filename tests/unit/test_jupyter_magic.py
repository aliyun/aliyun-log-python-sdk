# encoding: utf-8
"""Exercise the %log magic without a live notebook or an SLS endpoint."""

import pytest

pytest.importorskip("IPython")
pytest.importorskip("pandas")

from aliyun.log.ext.jupyter_magic import MyMagics
from aliyun.log.getlogsresponse import GetLogsResponse


@pytest.fixture
def magic(mocker):
    magic = MyMagics()
    magic.shell = mocker.Mock(user_ns={})
    magic.logclient = mocker.Mock()
    return magic


def test_log_collects_rows_across_pages(magic):
    rows = [
        {"__time__": "1700000000", "__source__": "a", "message": "first"},
        {"__time__": "1700000001", "__source__": "b", "message": "second"},
    ]
    magic.logclient.get_log_all.return_value = iter(
        GetLogsResponse({"meta": {"progress": "Complete"}, "data": page}, {})
        for page in (rows[:1], rows[1:], [])
    )

    frame = magic.log("*")

    assert magic.shell.user_ns["log_df"] is frame
    assert frame.index.name == "__time__"
    assert frame["__source__"].tolist() == ["a", "b"]
    assert frame["message"].tolist() == ["first", "second"]


def test_log_collects_legacy_query_rows(magic):
    response = GetLogsResponse._from_v1_resp(
        [{"__time__": "0", "__source__": "", "hits": "42"}],
        {"x-log-progress": "Complete"},
    )
    magic.logclient.get_log_all.return_value = iter([response])

    frame = magic.log("-1day ~ now", "* | select count(1) as hits")

    assert frame.to_dict("records") == [{"hits": "42"}]

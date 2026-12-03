import io
import xmlrpc.client

import pytest

import tapatalkcore as T


class _FakeResp:
    def __init__(self, body, status=200, headers=None):
        self._body = body
        self.status = status
        self._headers = headers or {"Content-Type": "application/xml"}

    def read(self):
        return self._body

    def getheaders(self):
        return list(self._headers.items())

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _xmlrpc_body(value):
    return xmlrpc.client.dumps((value,), methodresponse=True).encode("utf-8")


def test_xmlrpc_call_parses_response_and_records_warc(monkeypatch):
    payload = {"api_level": "3", "is_open": True, "guest_okay": True}
    calls = []

    def fake_urlopen(req, timeout=None):
        calls.append(req)
        return _FakeResp(_xmlrpc_body(payload))

    monkeypatch.setattr(T.urllib.request, "urlopen", fake_urlopen)

    class FakeWarc:
        def __init__(self):
            self.records = []

        def write_record(self, rtype, target, body, ctype, http_head=None,
                         request_line=None, request_headers=None):
            self.records.append((rtype, target, ctype))

    warc = FakeWarc()
    result = T.xmlrpc_call("https://example.com/mobiquo/mobiquo.php",
                           "get_config", (), warc=warc)
    assert result == payload
    assert len(calls) == 1
    assert warc.records == [("response", "https://example.com/mobiquo/mobiquo.php",
                             "application/xml")]


def test_xmlrpc_call_retries_on_5xx(monkeypatch):
    payload = {"ok": True}
    attempts = {"n": 0}

    def fake_urlopen(req, timeout=None):
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise T.urllib.error.HTTPError(req.full_url, 503, "busy", {}, None)
        return _FakeResp(_xmlrpc_body(payload))

    monkeypatch.setattr(T.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(T.time, "sleep", lambda s: None)

    result = T.xmlrpc_call("https://example.com/mobiquo/mobiquo.php", "get_config", ())
    assert result == payload
    assert attempts["n"] == 3


def test_xmlrpc_call_raises_api_error_on_result_false(monkeypatch):
    payload = {"result": False, "result_text": "forum not found"}

    def fake_urlopen(req, timeout=None):
        return _FakeResp(_xmlrpc_body(payload))

    monkeypatch.setattr(T.urllib.request, "urlopen", fake_urlopen)
    with pytest.raises(T.ApiError, match="forum not found"):
        T.xmlrpc_call("https://example.com/mobiquo/mobiquo.php", "get_topic", ("1", 0, 10))


def test_discover_forums_flattens_tree_and_skips_categories(monkeypatch):
    tree = [
        {"forum_id": "1", "forum_name": "Category", "sub_only": True, "child": [
            {"forum_id": "2", "forum_name": "Sub A", "sub_only": False, "child": []},
            {"forum_id": "3", "forum_name": "Sub B", "sub_only": False, "child": [
                {"forum_id": "4", "forum_name": "Sub B Sub", "sub_only": False,
                 "child": []},
            ]},
        ]},
        {"forum_id": "5", "forum_name": "Top-level forum", "sub_only": False,
         "child": []},
    ]

    def fake_call(api_url, method, params, warc=None, log=print):
        assert method == "get_forum"
        assert params == (True,)
        return tree

    monkeypatch.setattr(T, "xmlrpc_call", fake_call)
    forums = T.discover_forums("https://example.com/mobiquo/mobiquo.php")
    ids = {f["forum_id"] for f in forums}
    assert ids == {2, 3, 4, 5}
    by_id = {f["forum_id"]: f for f in forums}
    assert by_id[2]["parent_id"] == 1
    assert by_id[4]["parent_id"] == 3
    assert by_id[5]["parent_id"] is None
    assert all(not f["is_category"] for f in forums)


def test_iter_topics_dedupes_across_modes_and_paginates(monkeypatch):
    # PAGE_SIZE forced to 1 so a total of 2 topics takes 2 pages to walk.
    monkeypatch.setattr(T, "PAGE_SIZE", 1)
    pages = {
        "TOP": [{"total_topic_num": 1, "topics": [
            {"topic_id": "10", "topic_title": "Sticky"}]}],
        "ANN": [{"total_topic_num": 0, "topics": []}],
        "": [
            {"total_topic_num": 2, "topics": [
                {"topic_id": "11", "topic_title": "First"}]},
            {"total_topic_num": 2, "topics": [
                {"topic_id": "12", "topic_title": "Second"}]},
        ],
    }
    call_index = {}

    def fake_call(api_url, method, args, warc=None, log=print):
        assert method == "get_topic"
        mode = args[3] if len(args) > 3 else ""
        i = call_index.get(mode, 0)
        call_index[mode] = i + 1
        return pages[mode][i]

    monkeypatch.setattr(T, "xmlrpc_call", fake_call)
    result = list(T.iter_topics("https://x/mobiquo/mobiquo.php", 99, delay=0))
    ids = [tid for tid, _ in result]
    assert ids == [10, 11, 12]


def test_archive_forum_fetches_attachments_and_skips_private(monkeypatch, tmp_path):
    def fake_iter_topics(api_url, forum_id, warc=None, delay=0.0, log=print):
        yield 1, {"topic_title": "T1"}

    posts = [
        {"post_content": 'see <a href="https://outside.example/x">link</a>',
         "attachments": [
             {"url": "https://attachment.tapatalk-cdn.com/a.png",
              "can_view_url": True},
             {"url": "https://attachment.tapatalk-cdn.com/private.png",
              "can_view_url": False},
         ],
         "inlineattachments": []},
    ]

    def fake_iter_posts(api_url, topic_id, warc=None, delay=0.0, log=print):
        yield from posts

    fetched = []

    def fake_fetch_attachment(url, warc=None, log=print):
        fetched.append(url)
        return 200, 1234

    monkeypatch.setattr(T, "iter_topics", fake_iter_topics)
    monkeypatch.setattr(T, "iter_posts", fake_iter_posts)
    monkeypatch.setattr(T, "fetch_attachment", fake_fetch_attachment)

    outlinks_path = str(tmp_path / "outlinks.txt")
    stats = T.archive_forum("https://x/mobiquo/mobiquo.php", 42,
                            outlinks_path=outlinks_path, delay=0)

    assert stats["topics"] == 1
    assert stats["posts"] == 1
    assert fetched == ["https://attachment.tapatalk-cdn.com/a.png"]
    assert stats["attachments_fetched"] == 1
    assert stats["attachments_skipped_private"] == 1
    assert stats["outlinks"] == 1
    with open(outlinks_path) as fh:
        assert fh.read().strip() == "https://outside.example/x"


def test_archive_forum_records_api_error_without_failing_whole_forum(monkeypatch):
    def fake_iter_topics(api_url, forum_id, warc=None, delay=0.0, log=print):
        yield 1, {"topic_title": "T1"}
        yield 2, {"topic_title": "T2"}

    def fake_iter_posts(api_url, topic_id, warc=None, delay=0.0, log=print):
        if topic_id == 1:
            raise T.ApiError("get_thread: boom")
        yield {"post_content": "", "attachments": [], "inlineattachments": []}

    monkeypatch.setattr(T, "iter_topics", fake_iter_topics)
    monkeypatch.setattr(T, "iter_posts", fake_iter_posts)

    stats = T.archive_forum("https://x/mobiquo/mobiquo.php", 1, delay=0)
    assert stats["topics"] == 2
    assert stats["posts"] == 1
    assert len(stats["errors"]) == 1
    assert "topic 1" in stats["errors"][0]


def test_extract_outlinks_dedupes_and_sorts():
    content = ('<a href="https://b.example/">b</a> '
              '<a href="https://a.example/">a</a> '
              '<a href="https://a.example/">a again</a>')
    assert T.extract_outlinks(content) == ["https://a.example/", "https://b.example/"]


def test_extract_outlinks_empty():
    assert T.extract_outlinks("") == []
    assert T.extract_outlinks(None) == []


def test_fetch_attachment_records_response(monkeypatch):
    body = b"\x89PNG\r\n\x1a\nfakepngbytes"

    def fake_urlopen(req, timeout=None):
        return _FakeResp(body, headers={"Content-Type": "image/png"})

    monkeypatch.setattr(T.urllib.request, "urlopen", fake_urlopen)

    class FakeWarc:
        def __init__(self):
            self.records = []

        def write_record(self, rtype, target, payload, ctype, **kw):
            self.records.append((rtype, target, ctype, len(payload)))

    warc = FakeWarc()
    status, size = T.fetch_attachment("https://attachment.tapatalk-cdn.com/a.png",
                                      warc=warc)
    assert status == 200
    assert size == len(body)
    assert warc.records == [("response", "https://attachment.tapatalk-cdn.com/a.png",
                             "image/png", len(body))]


def test_fetch_attachment_returns_none_on_network_error(monkeypatch):
    def fake_urlopen(req, timeout=None):
        raise OSError("connection reset")

    monkeypatch.setattr(T.urllib.request, "urlopen", fake_urlopen)
    status, size = T.fetch_attachment("https://attachment.tapatalk-cdn.com/a.png")
    assert status is None
    assert size is None

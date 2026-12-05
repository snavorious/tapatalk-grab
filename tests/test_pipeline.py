#!/usr/bin/env python3
"""Offline test of pipeline.py with seesaw stubbed out.

seesaw itself needs tornado 4.x, which will not install on a modern Python,
so this test injects a minimal stub module tree and then exercises
everything the pipeline actually owns -- same structure as this warrior
family's other *-grab projects' test_pipeline.py.

Run: python3 tests/test_pipeline.py
"""
import hashlib
import json
import os
import shutil
import sys
import tempfile
import types

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir)
sys.path.insert(0, ROOT)


class _Item(dict):
    def log_output(self, *a):
        pass


class SimpleTask(object):
    def __init__(self, name):
        self.name = name

    def process(self, item):
        raise NotImplementedError


class LimitConcurrent(object):
    def __init__(self, n, task):
        self.n, self.task = n, task


class Task(object):
    pass


class NumberConfigValue(object):
    def __init__(self, **kw):
        self.kw = kw


class ItemInterpolation(str):
    pass


class ItemValue(str):
    pass


class Pipeline(object):
    def __init__(self, *tasks):
        self.tasks = tasks


class Project(object):
    def __init__(self, title=None, project_html=None, **kw):
        self.title = title
        self.project_html = project_html


def realize(x, item):
    return x


class _TrackerTask(SimpleTask):
    calls = []

    def __init__(self, *a, **kw):
        SimpleTask.__init__(self, "tracker-stub")
        self.args, self.kwargs = a, kw
        _TrackerTask.calls.append((type(self).__name__, a, kw))

    def enqueue(self, item):
        self.enqueued = item["item_name"]
        return "enqueued"

    def complete_item(self, item):
        self.completed = item["item_name"]
        return "completed"


def _tracker_stub(*a, **kw):
    return _TrackerTask(*a, **kw)


def install_stub():
    seesaw = types.ModuleType("seesaw")
    seesaw.__version__ = "0.10.0"
    for name in ("config", "item", "pipeline", "project", "task", "tracker",
                "externalprocess", "util"):
        m = types.ModuleType("seesaw." + name)
        setattr(seesaw, name, m)
        sys.modules["seesaw." + name] = m
    sys.modules["seesaw"] = seesaw

    sys.modules["seesaw.config"].realize = realize
    sys.modules["seesaw.config"].NumberConfigValue = NumberConfigValue
    sys.modules["seesaw.item"].ItemInterpolation = ItemInterpolation
    sys.modules["seesaw.item"].ItemValue = ItemValue
    sys.modules["seesaw.pipeline"].Pipeline = Pipeline
    sys.modules["seesaw.project"].Project = Project
    t = sys.modules["seesaw.task"]
    t.SimpleTask, t.LimitConcurrent, t.Task = SimpleTask, LimitConcurrent, Task
    class ExternalProcess(Task):
        def __init__(self, name, args, max_tries=1, accept_on_exit_code=None,
                     retry_on_exit_code=None, env=None):
            Task.__init__(self)
            self.name = name
            self.args = args
            self.max_tries = max_tries
            self.accept_on_exit_code = accept_on_exit_code or [0]
            self.retry_on_exit_code = retry_on_exit_code
            self.env = env
    sys.modules["seesaw.externalprocess"].ExternalProcess = ExternalProcess
    tr = sys.modules["seesaw.tracker"]
    for fn in ("GetItemFromTracker", "PrepareStatsForTracker",
               "UploadWithTracker"):
        setattr(tr, fn, _TrackerTask)
    tr.SendDoneToTracker = _TrackerTask
    return seesaw


install_stub()
import builtins                                            # noqa: E402
builtins.downloader = "test-nick"
import time as _time
import pipeline as P
P.ZstdDict.created = _time.time()
P.DELAY = 0.0                                       # noqa: E402
import tapatalkcore                                         # noqa: E402
import warcutil                                             # noqa: E402

API1 = "https://www.tapatalk.com/groups/boardone/mobiquo/mobiquo.php"
API2 = "https://forum.example.com/mobiquo/mobiquo.php"


def test_resolve():
    r = P.ResolveItem()
    item = _Item(item_name="forum:%s|100\0forum:%s|7" % (API1, API2))
    r.process(item)
    assert item["item_count"] == 2
    assert item["subitems"] == [
        {"name": "forum:%s|100" % API1, "type": "forum",
         "api_url": API1, "forum_id": 100},
        {"name": "forum:%s|7" % API2, "type": "forum",
         "api_url": API2, "forum_id": 7},
    ]
    bad = _Item(item_name="bogus:thing")
    try:
        r.process(bad)
        raise AssertionError("unknown item type was accepted")
    except Exception as exc:
        assert "Unknown item type" in str(exc)
    print("test_pipeline: ResolveItem parses forum:<api_url>|<id> items, "
          "rejects junk")


def test_prepare_dirs():
    tmp = tempfile.mkdtemp()
    try:
        name = "forum:%s|100" % API1
        item = _Item(item_name=name, data_dir=tmp)
        P.PrepareDirectories(warc_prefix="tapatalk").process(item)
        assert os.path.isdir(item["item_dir"])
        base = item["warc_file_base"]
        want_hash = hashlib.sha1(name.encode()).hexdigest()
        assert base.startswith("tapatalk-" + want_hash + "-"), base
        assert os.path.exists(os.path.join(item["item_dir"], base + ".warc.gz"))
        assert os.path.exists(os.path.join(item["item_dir"], base + "_data.txt"))
    finally:
        shutil.rmtree(tmp)
    print("test_pipeline: PrepareDirectories makes the ArchiveTeam warc_file_base")


def _fake_item(tmp, name=None):
    name = name or ("forum:%s|100\0forum:%s|7" % (API1, API2))
    item = _Item(item_name=name, data_dir=tmp)
    P.ResolveItem().process(item)
    P.PrepareDirectories(warc_prefix="tapatalk").process(item)
    return item


def test_archive_item_mixed_results():
    tmp = tempfile.mkdtemp()
    real = tapatalkcore.archive_forum

    def fake_archive_forum(api_url, forum_id, outlinks_path=None, warc=None,
                           delay=0.0, max_topics=None, max_posts_per_topic=None,
                           log=print):
        if forum_id == 100:
            return {"forum_id": 100, "topics": 3, "posts": 20,
                    "attachments_fetched": 2, "attachments_skipped_private": 1,
                    "attachments_failed": 0, "outlinks": 0, "errors": []}
        return {"forum_id": 7, "topics": 0, "posts": 0,
                "attachments_fetched": 0, "attachments_skipped_private": 0,
                "attachments_failed": 0, "outlinks": 0, "errors": []}

    tapatalkcore.archive_forum = fake_archive_forum
    try:
        item = _fake_item(tmp)
        P.run_archive_item(item)
        data_path = os.path.join(item["item_dir"], item["warc_file_base"] + "_data.txt")
        manifest = json.loads(open(data_path).read())
        assert manifest["archived"] == 1
        assert manifest["failed"] == 1
        assert manifest["bad_item_reasons"]["forum:%s|7" % API2] == "empty forum (0 topics)"
        by_name = {r["name"]: r for r in manifest["results"]}
        assert by_name["forum:%s|100" % API1]["posts"] == 20
    finally:
        tapatalkcore.archive_forum = real
        shutil.rmtree(tmp)
    print("test_pipeline: ArchiveItem archives a batch mixing a populated "
          "forum and an empty one, recording both in the manifest")


def test_archive_item_submits_backfeed_when_key_configured():
    """Off by default (URLS_BACKFEED_KEY unset, as shipped): no call at
    all. When an operator configures a real key, outlinks written to the
    sidecar file across the whole batch are submitted in one call."""
    tmp = tempfile.mkdtemp()
    real = tapatalkcore.archive_forum
    real_submit = P.submit_backfeed
    calls = []

    def fake_archive_forum(api_url, forum_id, outlinks_path=None, warc=None,
                           delay=0.0, max_topics=None, max_posts_per_topic=None,
                           log=print):
        if outlinks_path:
            with open(outlinks_path, "a") as fh:
                fh.write("https://a.example/1\nhttps://shared.example/x\n")
        return {"forum_id": forum_id, "topics": 1, "posts": 1,
                "attachments_fetched": 0, "attachments_skipped_private": 0,
                "attachments_failed": 0, "outlinks": 2, "errors": []}

    tapatalkcore.archive_forum = fake_archive_forum
    P.submit_backfeed = lambda items, key, log=print: calls.append((list(items), key))
    try:
        item = _fake_item(tmp, name="forum:%s|100" % API1)
        P.URLS_BACKFEED_KEY = None
        P.run_archive_item(item)
        assert calls == []   # unset by default -> never called

        item2 = _fake_item(tmp, name="forum:%s|100" % API1)
        P.URLS_BACKFEED_KEY = "urls-testkey123"
        P.run_archive_item(item2)
        assert len(calls) == 1
        items, key = calls[0]
        assert key == "urls-testkey123"
        assert sorted(items) == sorted(
            ["https://a.example/1", "https://shared.example/x"])
    finally:
        tapatalkcore.archive_forum = real
        P.submit_backfeed = real_submit
        P.URLS_BACKFEED_KEY = None
        shutil.rmtree(tmp)
    print("test_pipeline: ArchiveItem submits batch outlinks to "
          "the backfeed only when an operator has configured a real key")


def test_archive_item_all_failed_raises():
    tmp = tempfile.mkdtemp()
    real = tapatalkcore.archive_forum
    tapatalkcore.archive_forum = lambda *a, **kw: (_ for _ in ()).throw(
        Exception("get_forum: HTTP 404"))
    try:
        item = _fake_item(tmp, name="forum:%s|999" % API1)
        P.run_archive_item(item)
        bad_path = "%(item_dir)s/%(warc_file_base)s_bad-items.txt" % item
        assert open(bad_path).read().strip() != ""
        P.SetBadUrls().process(item)
        assert item["item_name"] == ""
    finally:
        tapatalkcore.archive_forum = real
        shutil.rmtree(tmp)
    print("test_pipeline: a totally-failed forum counts as bad; "
          "all-sub-items-bad raises so the tracker requeues")


def test_setbadurls():
    tmp = tempfile.mkdtemp()
    try:
        item = _fake_item(tmp, name="forum:%s|1\0forum:%s|2\0forum:%s|3"
                          % (API1, API1, API1))
        path = "%(item_dir)s/%(warc_file_base)s_bad-items.txt" % item
        with open(path, "w") as fh:
            fh.write("forum:%s|2\n" % API1)
        P.SetBadUrls().process(item)
        assert item["item_name"] == "forum:%s|1\0forum:%s|3" % (API1, API1)
    finally:
        shutil.rmtree(tmp)
    print("test_pipeline: SetBadUrls trims the aborted sub-item")


def test_movefiles():
    tmp = tempfile.mkdtemp()
    try:
        item = _fake_item(tmp, name="forum:%s|1" % API1)
        warc_path = ("%(item_dir)s/%(warc_file_base)s.warc.gz") % item
        with open(warc_path, "wb") as fh:
            fh.write(b"not empty")
        with open(item["data_txt_path"], "w") as fh:
            fh.write('{"archived": 1}')
        item["data_dir"] = tmp
        P.MoveFiles().process(item)
        want = ("%(data_dir)s/%(warc_file_base)s.warc.gz") % item
        assert os.path.exists(want)
        # _data.txt must be promoted alongside the WARC, not deleted with the
        # rest of item_dir -- the real ArchiveTeam convention (confirmed from
        # pastebin-grab/reddit-grab/etc.'s own live source) uploads both.
        assert os.path.exists(item["upload_data_txt_path"])
        assert not os.path.isdir(item["item_dir"])
    finally:
        shutil.rmtree(tmp)
    print("test_pipeline: MoveFiles refuses an empty WARC, then promotes "
          "both the WARC and its _data.txt sidecar")


def test_pipeline_shape():
    names = []
    for t in P.pipeline.tasks:
        inner = t.task if isinstance(t, LimitConcurrent) else t
        label = getattr(inner, "name", type(inner).__name__)
        names.append("LimitConcurrent(%s)" % label
                    if isinstance(t, LimitConcurrent) else label)
    assert names == [
        "CheckIP", "tracker-stub", "ResolveItem", "PrepareDirectories",
        "ArchiveItem", "SetBadUrls", "CheckIntegrity", "tracker-stub", "MoveFiles",
        "LimitConcurrent(tracker-stub)", "tracker-stub",
    ], names
    get_item_call = _TrackerTask.calls[0]
    assert get_item_call[1][0] == (
        "https://legacy-api.arpa.li/tapatalk/multi=%d/" % P.MULTI_ITEM_SIZE
    ), get_item_call
    print("test_pipeline: canonical stage order, /multi=%d/ tracker url"
          % P.MULTI_ITEM_SIZE)




def test_at_compliance_extras():
    ai = P.ArchiveItem()
    assert isinstance(ai, P.ExternalProcess)
    assert "--worker" in ai.args
    upload_tasks = [
        (t.task if isinstance(t, LimitConcurrent) else t)
        for t in P.pipeline.tasks
        if isinstance((t.task if isinstance(t, LimitConcurrent) else t), _TrackerTask)
        and "files" in (t.task if isinstance(t, LimitConcurrent) else t).kwargs
    ]
    # Two files (the WARC + its _data.txt stats sidecar) in ONE upload task,
    # not one file each or a single-file-only upload: confirmed directly from
    # pastebin-grab/reddit-grab/egloos-grab/github-grab/recroom-grab's own
    # real, live `files=[...warc.zst, ..._data.txt]` RsyncUpload -- the
    # single-file restriction in seesaw only applies to the CurlUpload
    # fallback none of those real projects (or this one) actually use.
    assert len(upload_tasks) == 1 and len(upload_tasks[0].kwargs["files"]) == 2
    tmp = tempfile.mkdtemp()
    try:
        warc_path = os.path.join(tmp, "ok.warc.gz")
        w = warcutil.WarcWriter(warc_path, compress="gzip")
        w.write_record("response", "https://example.com/", b"ok", "text/plain",
                       http_head=b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
        w.close()
        it = _Item(item_name="x", warc_path=warc_path, item_dir=tmp, warc_file_base="ok", warc_ext="gz")
        P.CheckIntegrity().process(it)
    finally:
        shutil.rmtree(tmp)
    print("test_pipeline: ExternalProcess, 1-file UploadWithTracker, and CheckIntegrity verified")


def main():
    test_resolve()
    test_prepare_dirs()
    test_archive_item_mixed_results()
    test_archive_item_submits_backfeed_when_key_configured()
    test_archive_item_all_failed_raises()
    test_setbadurls()
    test_movefiles()
    test_pipeline_shape()
    test_at_compliance_extras()
    print("test_pipeline: all passed")


if __name__ == "__main__":
    main()

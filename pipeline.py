# encoding=utf8
"""ArchiveTeam warrior pipeline for Tapatalk-enabled forums, via the mobile
XML-RPC API (`.../mobiquo/mobiquo.php`) rather than the HTML site. See
tapatalkcore.py's module docstring for why: the HTML site (both self-hosted
installs behind their own Cloudflare, and tapatalk.com/groups/* which is
Cloudflare-walled outright -- confirmed live, and confirmed against the
Internet Archive's own capture history getting 403 on most attempts
throughout 2025-2026) is not reachable by a plain recursive crawl, but the
mobile API that every Tapatalk app (including Tapatalk's own) depends on is.

Item names (as handed out by the tracker):

    forum:<api_url>|<forum_id>   one sub-forum's topics, posts, and freely
                                 viewable attachments

`api_url` is the board's own `.../mobiquo/mobiquo.php` URL (so this project
covers both tapatalk.com/groups/<slug>/mobiquo/mobiquo.php and any
self-hosted `<forum-domain>/mobiquo/mobiquo.php`); `forum_id` is that
board's own internal sub-forum id, from tapatalk-items' `get_forum` walk.
One item is one sub-forum (not a whole board) to keep item size bounded --
some boards run to hundreds of thousands of posts (tapascrape: ~16k API
calls for one mid-size board), too large for a single tracker item.

###########################################################################
Deployment
###########################################################################
`tapatalkcore.py` and `warcutil.py` live at the repo root alongside this
file -- required by `grab-base-df`'s own Dockerfile/
`Warrior.install_project()` git-clone path, which both expect `pipeline.py`
at the repository root.

    run-pipeline --concurrent 2 pipeline.py YOURNICKHERE
"""
from __future__ import annotations

import collections
import collections.abc
import hashlib
import json
import os
import re
import shutil
import socket
import sys
import tempfile
import time

for _name in ("MutableMapping", "Mapping", "MutableSequence", "Sequence",
             "Callable", "Iterable", "Container"):
    if not hasattr(collections, _name):
        setattr(collections, _name, getattr(collections.abc, _name))

_IS_WORKER = (__name__ == "__main__" and "--worker" in sys.argv[1:])

if not _IS_WORKER:
    import seesaw
    from seesaw.config import realize, NumberConfigValue
    from seesaw.externalprocess import ExternalProcess
    from seesaw.item import ItemInterpolation, ItemValue
    from seesaw.pipeline import Pipeline
    from seesaw.project import Project
    from seesaw.task import SimpleTask, LimitConcurrent
    from seesaw.tracker import GetItemFromTracker, PrepareStatsForTracker, \
        UploadWithTracker, SendDoneToTracker
else:
    class _DummyTask(object):
        pass
    SimpleTask = ExternalProcess = PrepareStatsForTracker = _DummyTask
    UploadWithTracker = SendDoneToTracker = _DummyTask


def _version_tuple(text):
    return tuple(int(p) for p in re.findall(r"\d+", text)[:3])


if not _IS_WORKER and _version_tuple(seesaw.__version__) < (0, 8, 5):
    raise Exception("This pipeline needs seesaw version 0.8.5 or higher "
                    "(found %s)." % seesaw.__version__)

try:
    HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    HERE = os.getcwd()
sys.path.insert(0, HERE)   # tapatalkcore.py/warcutil.py live right here, repo root
import tapatalkcore                                         # noqa: E402
import warcutil
from warcutil import WarcWriter, SOFTWARE, fetch_zstd_dict_meta, \
    submit_backfeed, verify_warc_integrity                                        # noqa: E402

###########################################################################
VERSION = "20261203.01"
USER_AGENT = tapatalkcore.USER_AGENT
OPERATOR = "Archive Team"
TRACKER_ID = "tapatalk"
TRACKER_HOST = "legacy-api.arpa.li"
MULTI_ITEM_SIZE = 1

DELAY = float(os.environ.get("TAPATALK_DELAY", "1.0"))
MAX_TOPICS = os.environ.get("TAPATALK_MAX_TOPICS")
MAX_TOPICS = int(MAX_TOPICS) if MAX_TOPICS else None
MAX_POSTS_PER_TOPIC = os.environ.get("TAPATALK_MAX_POSTS_PER_TOPIC")
MAX_POSTS_PER_TOPIC = int(MAX_POSTS_PER_TOPIC) if MAX_POSTS_PER_TOPIC else None

# Entirely optional, off by default: ArchiveTeam's real, live, automated path
# for feeding a grab's discovered outlinks into the separate URLs project
# (tracker `urls`; NOT the unrelated URLTeam project) -- see
# warcutil.submit_backfeed's docstring for the citations. The key is a
# project-and-queue-specific credential only ArchiveTeam issues when a
# project is actually registered; this project has none (see
# README/SUBMISSION.md), so this stays unset. NEVER set this to another
# project's real key.
URLS_BACKFEED_KEY = os.environ.get("TAPATALK_URLS_BACKFEED_KEY") or None

class ZstdDict(object):
    """Cached dictionary fetcher (30-minute TTL, matching ArchiveTeam/deviantart-grab).
    Caches negative (unavailable/404) lookups too so unregistered projects fall
    back to gzip without probing legacy-api.arpa.li on every work unit."""
    created = 0.0
    data = None
    dict_id = None
    dict_path = None
    _cache_dir = None

    @classmethod
    def _get_cache_dir(cls):
        if cls._cache_dir:
            return cls._cache_dir
        for cand_base in (os.environ.get("DATA_DIR"),
                          os.path.expanduser("~/.cache/archiveteam"),
                          tempfile.gettempdir()):
            if not cand_base:
                continue
            cand = os.path.join(cand_base, "zstdict")
            try:
                os.makedirs(cand, exist_ok=True)
                cls._cache_dir = cand
                return cand
            except OSError:
                continue
        return None

    @classmethod
    def get_dict(cls):
        now = time.time()
        if cls.created and (now - cls.created) < 1800:
            return cls.data, cls.dict_id, cls.dict_path
        cls.created = now
        try:
            import zstandard  # noqa: F401
        except ImportError:
            cls.data, cls.dict_id, cls.dict_path = None, None, None
            return None, None, None
        cache_dir = cls._get_cache_dir()
        zdict, zid = fetch_zstd_dict_meta(TRACKER_ID, cache_dir=cache_dir)
        cls.data = zdict
        cls.dict_id = zid
        cls.dict_path = (
            os.path.join(cache_dir, "zstdict-%s-%s.zst" % (TRACKER_ID, zid))
            if (zdict and zid and cache_dir) else None
        )
        return cls.data, cls.dict_id, cls.dict_path


ZSTD_DICT, ZSTD_DICT_ID = None, None
WARC_EXT = "gz"


###########################################################################
class CheckIP(SimpleTask):
    """Standard ArchiveTeam proxy/firewall detector."""

    def __init__(self):
        SimpleTask.__init__(self, "CheckIP")
        self._counter = 0

    def process(self, item):
        if self._counter <= 0:
            item.log_output("Checking IP address.")
            ip_set = set()
            for host in ("twitter.com", "youtube.com",
                         "microsoft.com", "icanhas.cheezburger.com",
                         "archiveteam.org"):
                ip_set.add(socket.gethostbyname(host))
            if len(ip_set) != 5:
                item.log_output("Got IP addresses: {0}".format(ip_set))
                item.log_output(
                    "Are you behind a firewall/proxy? That is a big no-no!")
                raise Exception(
                    "Are you behind a firewall/proxy? That is a big no-no!")
            self._counter = 10
        else:
            self._counter -= 1


ITEM_RE = re.compile(r"^forum:(.+)\|(\d+)$")


class ResolveItem(SimpleTask):
    """Split `item_name` (NUL-separated `forum:<api_url>|<forum_id>`
    entries) into sub-items."""

    def __init__(self):
        SimpleTask.__init__(self, "ResolveItem")

    def process(self, item):
        names = [n for n in item["item_name"].split("\0") if n.strip()]
        if not names:
            raise Exception("empty item_name")
        subitems = []
        for name in names:
            m = ITEM_RE.match(name)
            if not m:
                raise Exception("Unknown item type in %r (expected "
                                "forum:<api_url>|<forum_id>)" % name)
            subitems.append({"name": name, "type": "forum",
                             "api_url": m.group(1), "forum_id": int(m.group(2))})
        item["subitems"] = subitems
        item["item_count"] = len(subitems)
        item["item_value"] = subitems[0]["forum_id"]
        item.log_output("resolved %d item(s); first: %s"
                 % (len(subitems), subitems[0]["name"]))


class PrepareDirectories(SimpleTask):
    def __init__(self, warc_prefix):
        SimpleTask.__init__(self, "PrepareDirectories")
        self.warc_prefix = warc_prefix

    def process(self, item):
        item_name = item["item_name"]
        item_name_hash = hashlib.sha1(item_name.encode("utf8")).hexdigest()
        dirname = "/".join((item["data_dir"], item_name_hash))

        if os.path.isdir(dirname):
            shutil.rmtree(dirname)
        os.makedirs(dirname)

        item["item_dir"] = dirname
        item["item_name_hash"] = item_name_hash
        item["warc_file_base"] = "%s-%s-%s" % (
            self.warc_prefix, item_name_hash, time.strftime("%Y%m%d-%H%M%S"))
        zdict, zid, zpath = ZstdDict.get_dict()
        item["warc_ext"] = "zst" if (zdict and zid) else "gz"
        item["dict_project"] = TRACKER_ID
        item["dict_id"] = zid or ""
        item["zstd_dict_path"] = zpath
        item["warc_path"] = "%(item_dir)s/%(warc_file_base)s.warc.%(warc_ext)s" % item
        if zdict and zid:
            item["upload_warc_name"] = "%(warc_file_base)s.%(dict_project)s.%(dict_id)s.warc.zst" % item
        else:
            item["upload_warc_name"] = "%(warc_file_base)s.warc.gz" % item
        item["upload_warc_path"] = os.path.join(item["data_dir"], item["upload_warc_name"])
        item["data_txt_path"] = "%(item_dir)s/%(warc_file_base)s_data.txt" % item
        item["upload_data_txt_path"] = os.path.join(
            item["data_dir"], "%(warc_file_base)s_data.txt" % item)
        open(item["warc_path"], "w").close()
        open(item["data_txt_path"], "w").close()


def run_archive_item(item, log=print):
    """Run the archiver across every sub-item in `item` and write the WARC."""
    warc_path = item.get("warc_path") or ("%(item_dir)s/%(warc_file_base)s.warc." + item.get("warc_ext", "gz")) % item
    zdict = None
    zpath = item.get("zstd_dict_path")
    if zpath and os.path.exists(zpath):
        with open(zpath, "rb") as _zfh:
            zdict = _zfh.read()
    warc = WarcWriter(warc_path,
                      compress="zstd" if zdict else "gzip",
                      zstd_dict=zdict,
                      extra_fields={
                          "operator": OPERATOR,
                          "http-header-user-agent": USER_AGENT,
                          "x-wget-at-project-version": VERSION,
                          "x-wget-at-project-name": TRACKER_ID,
                          "x-wget-at-project-item-name":
                              item["item_name"].replace("\0", " ")[:200],
                          "x-wget-at-project-item-count": str(item["item_count"]),
                          "archiver": SOFTWARE,
                      })
    started = time.time()
    done, bad = [], []
    outlinks_path = "%(item_dir)s/%(warc_file_base)s_outlinks.txt" % item
    try:
        for sub in item["subitems"]:
            try:
                stats = tapatalkcore.archive_forum(
                    sub["api_url"], sub["forum_id"],
                    outlinks_path=outlinks_path, warc=warc, delay=DELAY,
                    max_topics=MAX_TOPICS,
                    max_posts_per_topic=MAX_POSTS_PER_TOPIC,
                    log=log)
            except Exception as exc:
                bad.append((sub["name"], "%s: %s" % (type(exc).__name__, exc)))
                log("  sub-item failed %s: %s" % (sub["name"], exc))
                continue
            if stats["topics"] == 0 and stats["posts"] == 0 and \
                    not stats["errors"]:
                bad.append((sub["name"], "empty forum (0 topics)"))
                log("  %s: empty forum" % sub["name"])
                continue
            done.append({"name": sub["name"], "type": sub["type"],
                         "stats": stats})
    finally:
        warc.close()

    if not done:
        with open("%(item_dir)s/%(warc_file_base)s_bad-items.txt" % item, "w",
                  encoding="utf-8") as fh:
            for name, _why in bad:
                fh.write("%s\n" % name)
        item["bad_items"] = [b[0] for b in bad]
        item["bad_item_reasons"] = dict(bad)
        if os.path.exists(warc_path):
            os.remove(warc_path)
        log("all %d sub-item(s) failed transiently; marked bad for tracker retry"
            % len(item["subitems"]))
        return item

    with open("%(item_dir)s/%(warc_file_base)s_bad-items.txt" % item, "w",
              encoding="utf-8") as fh:
        for name, _why in bad:
            fh.write("%s\n" % name)
    item["bad_items"] = [b[0] for b in bad]
    item["bad_item_reasons"] = dict(bad)

    if URLS_BACKFEED_KEY and os.path.exists(outlinks_path):
        with open(outlinks_path, encoding="utf-8") as fh:
            all_outlinks = sorted({line.strip() for line in fh if line.strip()})
        if all_outlinks:
            submit_backfeed(all_outlinks, URLS_BACKFEED_KEY,
                           log=log)

    with open("%(item_dir)s/%(warc_file_base)s_data.txt" % item, "w",
              encoding="utf-8") as fh:
        fh.write(json.dumps({
            "item": item["item_name"][:200],
            "item_count": item["item_count"],
            "archived": len(done),
            "failed": len(bad),
            "bad_items": [b[0] for b in bad],
            "bad_item_reasons": dict(bad),
            "pipeline_version": VERSION,
            "archiver": SOFTWARE,
            "seconds": round(time.time() - started, 2),
            "results": [{"name": d["name"], **d["stats"]} for d in done],
        }, default=str) + "\n")

    log("item complete: %d/%d archived, %d failed, %.1fs"
             % (len(done), item["item_count"], len(bad),
                time.time() - started))


class ArchiveItem(ExternalProcess):
    """Non-blocking download stage running in a child OS process so Tornado's
    IOLoop stays responsive for concurrent items, uploads, and UI heartbeats."""

    def __init__(self):
        ExternalProcess.__init__(
            self,
            name="ArchiveItem",
            args=[sys.executable, os.path.join(HERE, "pipeline.py"), "--worker"],
            max_tries=1,
            accept_on_exit_code=[0],
            env=dict(os.environ, PYTHONIOENCODING="utf-8"),
        )

    def stdin_data(self, item):
        payload = {
            "item_name": item["item_name"],
            "item_dir": item["item_dir"],
            "warc_file_base": item["warc_file_base"],
            "warc_ext": item.get("warc_ext", "gz"),
            "warc_path": item.get("warc_path"),
            "item_count": item["item_count"],
            "subitems": item["subitems"],
            "item_type": item.get("item_type"),
            "item_value": item.get("item_value"),
            "dict_id": item.get("dict_id"),
            "zstd_dict_path": item.get("zstd_dict_path"),
        }
        return json.dumps(payload).encode("utf-8")


class SetBadUrls(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, "SetBadUrls")

    def process(self, item):
        item["item_name_original"] = item["item_name"]
        items = item["item_name"].split("\0")
        items_lower = [n.lower() for n in items]
        path = "%(item_dir)s/%(warc_file_base)s_bad-items.txt" % item
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as fh:
                for aborted in fh:
                    aborted = aborted.strip().lower()
                    if not aborted:
                        continue
                    try:
                        index = items_lower.index(aborted)
                    except ValueError:
                        item.log_output("bad-items lists unknown id %r" % aborted)
                        continue
                    item.log_output("Item %s is aborted." % aborted)
                    items.pop(index)
                    items_lower.pop(index)
        item["item_name"] = "\0".join(items)


class CheckIntegrity(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, "CheckIntegrity")

    def process(self, item):
        if len(item["item_name"]) == 0:
            item.log_output("Skipping CheckIntegrity.")
            return
        warc_path = item.get("warc_path") or (
            "%(item_dir)s/%(warc_file_base)s.warc.%(warc_ext)s" % item)
        zdict = None
        zpath = item.get("zstd_dict_path")
        if zpath and os.path.exists(zpath):
            with open(zpath, "rb") as fh:
                zdict = fh.read()
        warcutil.verify_warc_integrity(warc_path, zstd_dict=zdict, log=item.log_output)


class MaybePrepareStatsForTracker(PrepareStatsForTracker):
    def process(self, item):
        if len(item["item_name"]) == 0:
            item["stats"] = {}
            return
        return super(MaybePrepareStatsForTracker, self).process(item)


class MaybeUploadWithTracker(UploadWithTracker):
    def enqueue(self, item):
        if len(item["item_name"]) == 0:
            item.log_output("Skipping UploadWithTracker.")
            return self.complete_item(item)
        return super(MaybeUploadWithTracker, self).enqueue(item)


class MaybeSendDoneToTracker(SendDoneToTracker):
    def enqueue(self, item):
        if len(item["item_name"]) == 0:
            return self.complete_item(item)
        return super(MaybeSendDoneToTracker, self).enqueue(item)


class MoveFiles(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, "MoveFiles")

    def process(self, item):
        if len(item["item_name"]) == 0:
            shutil.rmtree("%(item_dir)s" % item, ignore_errors=True)
            return
        warc_path = item.get("warc_path") or (
            "%(item_dir)s/%(warc_file_base)s.warc.%(warc_ext)s" % item)
        upload_warc_path = item.get("upload_warc_path") or (
            "%(data_dir)s/%(warc_file_base)s.warc.gz" % item)
        if os.path.exists("%(item_dir)s/%(warc_file_base)s.warc" % item):
            raise Exception("WARC was not compressed -- check warcutil output")
        if not os.path.exists(warc_path) or not os.path.getsize(warc_path):
            raise Exception("WARC is empty -- nothing was captured")
        os.rename(warc_path, upload_warc_path)
        # The real ArchiveTeam convention (confirmed directly from
        # pastebin-grab/reddit-grab/egloos-grab/github-grab/recroom-grab's own
        # live source -- all current, some updated within days of this check)
        # uploads the WARC AND its `_data.txt` stats sidecar together, as two
        # files in one RsyncUpload -- `files=[...warc.zst,
        # ..._data.txt]` in every one of those real pipelines.
        # RsyncUpload (what every one of those real projects actually uses,
        # same as this one) has no single-file restriction; that limit only
        # applies to the CurlUpload fallback path seesaw itself supports,
        # which none of them use. Promote `_data.txt` here too, before the
        # item_dir it currently lives in gets removed, or the per-item
        # archived/failed/outlinks/sub-item stats this records are lost
        # instead of landing in the real upload.
        data_txt_path = item.get("data_txt_path") or (
            "%(item_dir)s/%(warc_file_base)s_data.txt" % item)
        upload_data_txt_path = item.get("upload_data_txt_path") or (
            "%(data_dir)s/%(warc_file_base)s_data.txt" % item)
        if os.path.exists(data_txt_path):
            os.rename(data_txt_path, upload_data_txt_path)
        shutil.rmtree("%(item_dir)s" % item)


def get_hash(filename):
    with open(filename, "rb") as in_file:
        return hashlib.sha1(in_file.read()).hexdigest()


CWD = HERE
PIPELINE_SHA1 = get_hash(os.path.join(CWD, "pipeline.py"))
TAPATALKCORE_SHA1 = get_hash(os.path.join(CWD, "tapatalkcore.py"))
WARCUTIL_SHA1 = get_hash(os.path.join(CWD, "warcutil.py"))


def stats_id_function(item):
    return {
        "pipeline_hash": PIPELINE_SHA1,
        "tapatalkcore_hash": TAPATALKCORE_SHA1,
        "warcutil_hash": WARCUTIL_SHA1,
        "python_version": sys.version,
    }


###########################################################################
if not _IS_WORKER:
    project = Project(
        title="tapatalk",
        project_html="""
        <h2>Tapatalk
            <span class="links">
                <a href="https://tapatalk.com/">Website</a> &middot;
                <a href="https://tracker.archiveteam.org/tapatalk/">Leaderboard</a>
            </span>
        </h2>
        <p>Tapatalk-enabled forums (self-hosted plugin or tapatalk.com/groups
        hosted boards). The HTML site is Cloudflare-walled; this pipeline uses
        the mobile XML-RPC API every Tapatalk app depends on instead, which is
        not behind that wall.</p>
        """,
    )

    pipeline = Pipeline(
        CheckIP(),
        GetItemFromTracker("https://%s/%s/multi=%d/"
                           % (TRACKER_HOST, TRACKER_ID, MULTI_ITEM_SIZE),
                           downloader, VERSION),
        ResolveItem(),
        PrepareDirectories(warc_prefix="tapatalk"),
        ArchiveItem(),
        SetBadUrls(),
        CheckIntegrity(),
        MaybePrepareStatsForTracker(
            defaults={"downloader": downloader, "version": VERSION},
            file_groups={
                "data": [
                    ItemInterpolation("%(warc_path)s")
                ]
            },
            id_function=stats_id_function,
        ),
        MoveFiles(),
        LimitConcurrent(
            NumberConfigValue(min=1, max=6, default="1",
                              name="shared:rsync_threads", title="Rsync threads",
                              description="The maximum number of concurrent uploads."),
            MaybeUploadWithTracker(
                "https://%s/%s" % (TRACKER_HOST, TRACKER_ID),
                downloader=downloader,
                version=VERSION,
                files=[
                    ItemInterpolation("%(upload_warc_path)s"),
                    ItemInterpolation("%(upload_data_txt_path)s")
                ],
                rsync_target_source_path=ItemInterpolation("%(data_dir)s/"),
                rsync_extra_args=[
                    "--recursive",
                    "--partial",
                    "--partial-dir", ".rsync-tmp",
                    "--min-size", "1",
                    "--no-compress",
                    "--compress-level", "0"
                ]
            ),
        ),
        MaybeSendDoneToTracker(
            tracker_url="https://%s/%s" % (TRACKER_HOST, TRACKER_ID),
            stats=ItemValue("stats")
        )
    )


def _worker_main():
    payload = json.load(sys.stdin)
    run_archive_item(payload, log=lambda m: print(m, flush=True))
    return 0


if _IS_WORKER:
    sys.exit(_worker_main())

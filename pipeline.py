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
import time

for _name in ("MutableMapping", "Mapping", "MutableSequence", "Sequence",
             "Callable", "Iterable", "Container"):
    if not hasattr(collections, _name):
        setattr(collections, _name, getattr(collections.abc, _name))

import seesaw
from seesaw.config import realize, NumberConfigValue
from seesaw.item import ItemInterpolation, ItemValue
from seesaw.pipeline import Pipeline
from seesaw.project import Project
from seesaw.task import SimpleTask, LimitConcurrent
from seesaw.tracker import GetItemFromTracker, PrepareStatsForTracker, \
    UploadWithTracker, SendDoneToTracker


def _version_tuple(text):
    return tuple(int(p) for p in re.findall(r"\d+", text)[:3])


if _version_tuple(seesaw.__version__) < (0, 8, 5):
    raise Exception("This pipeline needs seesaw version 0.8.5 or higher "
                    "(found %s)." % seesaw.__version__)

try:
    HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    HERE = os.getcwd()
sys.path.insert(0, HERE)   # tapatalkcore.py/warcutil.py live right here, repo root
import tapatalkcore                                         # noqa: E402
from warcutil import WarcWriter, SOFTWARE, fetch_zstd_dict_meta, \
    submit_backfeed                                        # noqa: E402

###########################################################################
VERSION = "20261203.01"
USER_AGENT = tapatalkcore.USER_AGENT
OPERATOR = "Archive Team"
TRACKER_ID = "tapatalk"
TRACKER_HOST = "legacy-api.arpa.li"
MULTI_ITEM_SIZE = 10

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

try:
    import zstandard                                       # noqa: F401
    ZSTD_DICT, ZSTD_DICT_ID = fetch_zstd_dict_meta(TRACKER_ID)
except Exception:
    ZSTD_DICT, ZSTD_DICT_ID = None, None
WARC_EXT = "zst" if ZSTD_DICT else "gz"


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
            for host in ("twitter.com", "facebook.com", "youtube.com",
                         "microsoft.com", "icanhas.cheezburger.com",
                         "archiveteam.org"):
                ip_set.add(socket.gethostbyname(host))
            if len(ip_set) != 6:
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
        item["warc_ext"] = WARC_EXT
        item["dict_project"] = TRACKER_ID
        item["dict_id"] = ZSTD_DICT_ID or "nodict"
        open(("%(item_dir)s/%(warc_file_base)s.warc." + WARC_EXT) % item,
             "w").close()
        open("%(item_dir)s/%(warc_file_base)s_data.txt" % item, "w").close()


class ArchiveItem(SimpleTask):
    """The download stage: run tapatalkcore against every sub-item, write the
    per-item WARC. Failures are raised so seesaw retries the item and the
    tracker eventually requeues it."""

    def __init__(self):
        SimpleTask.__init__(self, "ArchiveItem")

    def process(self, item):
        warc_path = ("%(item_dir)s/%(warc_file_base)s.warc." + WARC_EXT) % item
        warc = WarcWriter(warc_path,
                          compress="zstd" if ZSTD_DICT else "gzip",
                          zstd_dict=ZSTD_DICT,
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
                        log=item.log_output)
                except Exception as exc:
                    bad.append((sub["name"], "%s: %s" % (type(exc).__name__, exc)))
                    item.log_output("  sub-item failed %s: %s" % (sub["name"], exc))
                    continue
                if stats["topics"] == 0 and stats["posts"] == 0 and \
                        not stats["errors"]:
                    bad.append((sub["name"], "empty forum (0 topics)"))
                    item.log_output("  %s: empty forum" % sub["name"])
                    continue
                done.append({"name": sub["name"], "type": sub["type"],
                             "stats": stats})
        finally:
            warc.close()

        if not done:
            raise Exception("all %d sub-item(s) failed; first error: %s"
                            % (len(item["subitems"]),
                               bad[0][1] if bad else "unknown"))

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
                               log=item.log_output)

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

        item.log_output("item complete: %d/%d archived, %d failed, %.1fs"
                 % (len(done), item["item_count"], len(bad),
                    time.time() - started))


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


class MaybeSendDoneToTracker(SendDoneToTracker):
    def enqueue(self, item):
        if len(item["item_name"]) == 0:
            return self.complete_item(item)
        return super(MaybeSendDoneToTracker, self).enqueue(item)


class MoveFiles(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, "MoveFiles")

    def process(self, item):
        if os.path.exists("%(item_dir)s/%(warc_file_base)s.warc" % item):
            raise Exception("WARC was not compressed -- check warcutil output")
        if not os.path.getsize(
                ("%(item_dir)s/%(warc_file_base)s.warc." + WARC_EXT) % item):
            raise Exception("WARC is empty -- nothing was captured")

        os.rename(("%(item_dir)s/%(warc_file_base)s.warc." + WARC_EXT) % item,
                  ("%(data_dir)s/%(warc_file_base)s.%(dict_project)s."
                   "%(dict_id)s.warc." + WARC_EXT) % item)
        os.rename("%(item_dir)s/%(warc_file_base)s_data.txt" % item,
                  "%(data_dir)s/%(warc_file_base)s_data.txt" % item)
        bad = "%(item_dir)s/%(warc_file_base)s_bad-items.txt" % item
        if os.path.exists(bad) and os.path.getsize(bad):
            os.rename(bad, "%(data_dir)s/%(warc_file_base)s_bad-items.txt" % item)
        outlinks = "%(item_dir)s/%(warc_file_base)s_outlinks.txt" % item
        if os.path.exists(outlinks) and os.path.getsize(outlinks):
            os.rename(outlinks, "%(data_dir)s/%(warc_file_base)s_outlinks.txt" % item)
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
    PrepareStatsForTracker(
        defaults={"downloader": downloader, "version": VERSION},
        file_groups={
            "data": [
                ItemInterpolation(
                    "%(item_dir)s/%(warc_file_base)s.warc." + WARC_EXT)
            ]
        },
        id_function=stats_id_function,
    ),
    MoveFiles(),
    LimitConcurrent(
        NumberConfigValue(min=1, max=6, default="1",
                          name="shared:rsync_threads", title="Rsync threads",
                          description="The maximum number of concurrent uploads."),
        UploadWithTracker(
            "https://%s/%s" % (TRACKER_HOST, TRACKER_ID),
            downloader=downloader,
            version=VERSION,
            files=[
                ItemInterpolation(
                    "%(data_dir)s/%(warc_file_base)s.%(dict_project)s."
                    "%(dict_id)s.warc." + WARC_EXT),
                ItemInterpolation("%(data_dir)s/%(warc_file_base)s_data.txt")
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

# Submission notes: tapatalk-grab

## 0. Why this, why now

This project started from a direct question asked of this session: "is
there any way around for tapatalk?" -- after an earlier pass had
concluded Tapatalk's HTML site was simply blocked and left it there. It
wasn't the final answer. Investigated by hand against the real, live
`tapatalk.com`:

* A plain fetch of `tapatalk.com` or any `tapatalk.com/groups/<slug>`
  returns HTTP 403, a Cloudflare bot-management response. Confirmed not
  sandbox-specific: the Internet Archive's own CDX capture history for
  `discuss.com.hk` and (separately, the relevant check here)
  `tapatalk.com` itself shows the Wayback Machine's own well-reputed
  crawler getting 403 on the large majority of its own attempts
  throughout 2025-2026.
* But a public GitHub project, [edelkas/tapascrape](https://github.com/edelkas/tapascrape),
  documents scraping a real Cloudflare-walled Tapatalk board via a
  different, undocumented endpoint: `<board>/mobiquo/mobiquo.php`, an
  XML-RPC API every Tapatalk mobile app depends on to show forum content
  (the apps can't solve a JS challenge either, so this endpoint can't
  carry the same challenge). That tool's own `net/api.py` was read
  directly to get the exact method signatures right (my own first manual
  XML-RPC attempts against this API returned empty placeholder results
  because of wrong argument arity -- `get_forum` needs a boolean
  argument, `get_thread` needs four positional arguments including a
  trailing boolean -- fixed by matching tapascrape's own call shapes).
* Confirmed live, independently of tapascrape's own claims: `get_forum`,
  `get_topic`, and `get_thread` against `tapatalk.com/groups/
  tapatalksupport` all return real HTTP 200 with real forum/topic/post
  data, no Cloudflare challenge at all.
* A real, non-obvious bug found during that live check: `byte[]`-typed
  API fields (post content, forum/topic names) decode to
  `xmlrpc.client.Binary` objects in Python, not `str` -- the first live
  `archive_forum()` run crashed on exactly this (`extract_outlinks`
  given a `Binary` instead of a string). Fixed with a recursive
  `decode()` (same shape as tapascrape's own fix for the identical
  issue), applied inside `xmlrpc_call()` so every caller gets clean
  `str` data automatically. Covered by `test_discover_forums_...` via a
  real nested-tree nested-category case, and implicitly by every other
  live-data test.
* Attachments: a real post in `tapatalksupport`'s "Announcements and
  Tutorials" forum (topic 48297) was found with an inline image
  attachment. Its `url` field (`attachment.tapatalk-cdn.com/...`) was
  fetched directly with a plain HTTPS GET -- HTTP 200, valid PNG bytes,
  no login, no Cloudflare challenge. This directly informed the
  `can_view_url` check in `fetch_attachment`/`archive_forum`: only
  entries the API itself marks viewable are fetched; `false` ones are
  counted as `attachments_skipped_private` and left alone, since that's
  the forum's own real permission system, not a crawler gap.

## 1. What this project is, in brief

Two repositories, the same two-stage shape every project in this warrior
family uses:

* `tapatalk-items` (seeder): given an operator-supplied list of board API
  URLs (there is no public directory of every Tapatalk-enabled forum to
  discover this from), walks each board's real `get_forum` tree and
  emits `forum:<api_url>|<forum_id>` for every real sub-forum.
* `tapatalk-grab` (this repo): consumes those items and archives every
  topic, every post's text, and every freely-viewable attachment in that
  sub-forum via the same API, entirely bypassing the Cloudflare wall on
  the HTML site.

## 2. Test status

```
$ python3 -m pytest tests/           # tapatalk-grab: 19 tests, all pass
                                      #   (11 tapatalkcore, 8 pipeline)
$ python3 -m pytest tests/           # tapatalk-items: 6 tests, all pass
```

All offline (mocked XML-RPC responses, stubbed seesaw); pass on a fresh
clone.

**Live-verified against real boards, not just unit-tested**:
`discover_forums()` and `archive_forum()` were run directly against
`tapatalk.com/groups/tapatalksupport` (forum tree: 5 real sub-forums;
`archive_forum()` run with `max_topics=2, max_posts_per_topic=5` against
its "Announcements and Tutorials" forum, correctly archiving 2 real
topics/2 real posts with a clean 11-record WARC) and separately against
`tapatalk.com/groups/metanetfr` (forum tree: 41 real sub-forums, via
`tapatalk-items`). The attachment path was exercised end to end against
the real attachment found in topic 48297 (see §0), producing a correct
4-record WARC (request/response pair for `get_thread`, request/response
pair for the attachment fetch) confirmed readable via `warcio`'s own
`ArchiveIterator`.

**`run-warrior3`-equivalent validation: done.** The actual, unmodified
`run-pipeline3` (seesaw-kit 0.10.3) was run against this project, live,
end to end, against the real live site -- only the tracker (a local mock
HTTP server) and the upload target (a local `rsync --daemon`) were
mocked. One real item (`forum:https://www.tapatalk.com/groups/
tapatalksupport/mobiquo/mobiquo.php|100`, capped to 2 topics/3 posts each
via `TAPATALK_MAX_TOPICS`/`TAPATALK_MAX_POSTS_PER_TOPIC` to keep the run
short) went through the complete pipeline: fetched real topics/posts from
the live API, archived correctly, produced a real 25,230-byte WARC,
uploaded it via a real rsync transfer under the correct `<prefix>-<hash>-
<timestamp>.<project>.<dict_id>.warc.gz` naming convention, and got a
real tracker `done` confirmation.

## 3. Still open

* **No real tracker, channel, or project id.**
* **`boards.txt` is entirely operator-curated.** This project does not
  (and structurally cannot, without some external directory of Tapatalk
  installs) discover which forums on the internet run Tapatalk on its
  own.
* **Scale per board varies enormously.** tapascrape reports ~16k API
  calls for one mid-size board (`metanetfr`, ~460k posts); the
  one-sub-forum-per-item design keeps individual tracker items bounded,
  but a handful of very large sub-forums could still run long.
* **`can_view_url: false` attachments are a real, deliberate gate** (the
  forum's own permission system -- e.g. staff-only or logged-in-members-
  only attachments) and are recorded as skipped, not attempted with any
  workaround, matching this family's standing "never bypass a real
  access control" line.

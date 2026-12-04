# tapatalk-grab

An ArchiveTeam-style warrior pipeline for Tapatalk-enabled forums --
self-hosted boards running the Tapatalk plugin, and boards hosted on
Tapatalk Groups (`tapatalk.com/groups/<slug>`) -- via the mobile XML-RPC
API every Tapatalk app depends on, rather than the HTML site.

## Why this, why now

Tapatalk's main HTML site sits behind Cloudflare. Confirmed live: a plain
fetch of `tapatalk.com` or any `tapatalk.com/groups/<slug>` page returns
HTTP 403 with a Cloudflare "Attention Required" / bot-management response.
This is not a sandbox artifact -- the Internet Archive's own Wayback
Machine crawler (whitelisted, well-reputed) has gotten HTTP 403 on the
large majority of its own attempts against `tapatalk.com` throughout
2025-2026 (confirmed via the CDX API's own capture history: roughly 90%+
403 in recent months, versus near-100% success in 2023-2024, meaning this
block is a relatively recent addition). ArchiveBot's wget-lua, with no
browser and no way to solve a JS challenge, fares no better.

But every Tapatalk app -- iOS, Android, and Tapatalk's own -- talks to a
separate, undocumented-but-public endpoint at
`<board>/mobiquo/mobiquo.php`: an XML-RPC API returning full forum/topic/
post data. Confirmed live against `tapatalk.com/groups/tapatalksupport`
and `tapatalk.com/groups/metanetfr`: this endpoint answers a real 200 with
real structured data, with **no Cloudflare challenge at all** -- it can't
have one, since the apps that depend on it (including Tapatalk's own)
could not solve a JS challenge either. Protocol shape and pagination
cross-checked against [edelkas/tapascrape](https://github.com/edelkas/tapascrape),
an independent, public scraper that reaches the same conclusion and the
same endpoint for the same reason; everything in this project's own
`tapatalkcore.py` was independently re-verified live against real boards
(see SUBMISSION.md), not just copied from that prior art.

**Attachments**: a post's `attachments`/`inlineattachments` entries
include a `url` pointing at `attachment.tapatalk-cdn.com` when
`can_view_url` is true. Confirmed live: a plain HTTPS GET on that CDN URL
returns the file with no login and no Cloudflare challenge (the CDN host
does not carry the main site's bot-management rule). `can_view_url: false`
entries (private/mod-only attachments) are recorded as skipped, not
fetched -- that is the forum's own real permission system, not a crawler
gap, and attempting to get around it would be exactly the kind of access-
control bypass this warrior family does not do.

## What ArchiveBot genuinely cannot reach here

Nothing that this project also cannot reach, as far as has been found:
topic/post text and freely-viewable attachments are both obtainable live
via the API. The one real gate is `can_view_url: false` attachments,
which are a deliberate forum permission (not a crawler-technical gap) and
are left alone.

## Item shape

One item is one **sub-forum** within one board (`forum:<api_url>|
<forum_id>`), not a whole board -- some boards run to hundreds of
thousands of posts (tapascrape: ~16k API calls for one mid-size board),
too large for a single tracker item. See the companion
[`tapatalk-items`](https://github.com/snavorious/tapatalk-items) seeder for
how sub-forum ids are discovered from a list of board API URLs.

## What gets archived, per sub-forum

- Every topic (sticky, announcement, and normal listings, deduped)
- Every post's text, author, and timestamp, via `get_thread` pagination
- Every freely-viewable (`can_view_url: true`) attachment's binary bytes
- Outbound links found in post text (`<a href="http...">`), written to a
  sidecar file for optional submission to ArchiveTeam's URLs project (off
  by default -- see `TAPATALK_URLS_BACKFEED_KEY` in pipeline.py; this
  project has no registered key of its own)

Every XML-RPC request/response pair and every attachment fetch is
recorded as a WARC `request`/`response` pair, so the raw evidence of what
was asked for and returned is preserved, not just a derived JSON summary.

## Deployment

`tapatalkcore.py` and `warcutil.py` live at the repo root alongside
`pipeline.py` -- required by `grab-base-df`'s own
`Warrior.install_project()` git-clone path.

```
run-pipeline --concurrent 2 pipeline.py YOURNICKHERE
```

Environment knobs (all optional): `TAPATALK_DELAY` (seconds between API
calls, default 1.0), `TAPATALK_MAX_TOPICS` / `TAPATALK_MAX_POSTS_PER_TOPIC`
(safety caps, unset in production), `TAPATALK_URLS_BACKFEED_KEY`.

## Legal / etiquette

`robots.txt` is not consulted, per this warrior family's standing
"robots.txt does not bind archival preservation crawling" convention. The
API itself is rate-limited client-side here (`TAPATALK_DELAY`, default one
request per second) out of politeness, not because the API enforces it.

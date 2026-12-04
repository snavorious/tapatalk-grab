"""tapatalkcore.py - archive one Tapatalk sub-forum via the mobile XML-RPC API.

Every Tapatalk-enabled forum -- whether self-hosted (plugin at
`<forum>/mobiquo/mobiquo.php`) or hosted on Tapatalk Groups
(`tapatalk.com/groups/<slug>/mobiquo/mobiquo.php`) -- exposes this endpoint
for its own mobile apps. Confirmed live: on tapatalk.com, the HTML pages sit
behind a Cloudflare challenge (plain fetch -> 403, Internet Archive's own
crawler has gotten a 403 on the vast majority of its attempts throughout
2025-2026), but this XML-RPC endpoint answers real content with a plain 200,
no challenge, because the apps that depend on it (including Tapatalk's own)
could not solve a JS challenge either. Reverse-engineered API shape and
pagination confirmed against edelkas/tapascrape (MIT-ish, MIT-licensed,
public), and independently verified here against a live board
(tapatalksupport) for get_forum/get_topic/get_thread.

Attachments: a post's `attachments`/`inlineattachments` entries point at
`attachment.tapatalk-cdn.com` when `can_view_url` is true -- confirmed live,
a plain HTTPS GET on that CDN returns the file with no login and no
Cloudflare challenge (the CDN host does not carry the same bot-management
rule as the main site). `can_view_url: false` entries are left unfetched --
that is this forum's own permission system (private/mod-only attachment),
not a crawler gap, and is recorded as such rather than attempted.
"""
from __future__ import annotations

import html
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import xmlrpc.client

USER_AGENT = "Tapatalk/4.9.8 (iPhone; iOS 14.0; tapatalk-grab/0.1)"
PAGE_SIZE = 50  # the API itself caps topic/post pages at 50 regardless of what's asked
TOPIC_MODES = ("TOP", "ANN", "")  # sticky, announcement, normal listings
HREF_RE = re.compile(r'href=["\']?(https?://[^"\'<>\s]+)', re.IGNORECASE)


class ApiError(Exception):
    """The API answered (HTTP 200, valid XML-RPC) but reported a failure."""


def decode(value):
    """The API's `byte[]` fields (post content, titles, names, ...) arrive as
    xmlrpc.client.Binary (base64-decoded bytes) rather than plain str --
    Python's xmlrpc.client does this for any XML-RPC <base64> value, which is
    how the Tapatalk API encodes anything that might contain non-ASCII text.
    Recursively unwrap those back to str everywhere in a parsed result,
    matching tapascrape's own `decode()`.
    """
    if isinstance(value, xmlrpc.client.Binary):
        return value.data.decode("utf-8", "replace")
    if isinstance(value, dict):
        return {k: decode(v) for k, v in value.items()}
    if isinstance(value, list):
        return [decode(v) for v in value]
    return value


import ipaddress as _ipaddress
import socket as _socket


def _is_reserved_ip(ip_str):
    try:
        addr = _ipaddress.ip_address(ip_str)
    except ValueError:
        return False
    if getattr(addr, "ipv4_mapped", None):
        addr = addr.ipv4_mapped
    return (addr.is_private or addr.is_loopback or addr.is_link_local
            or addr.is_multicast or addr.is_reserved or addr.is_unspecified)


def _check_public_url(url):
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError("Unsupported URL scheme or host: %r" % url)
    host = parsed.hostname
    if host.lower() in ("localhost", "localhost.localdomain") or host.lower().endswith(".local"):
        raise ValueError("Blocked reserved host: %s" % host)
    try:
        _ipaddress.ip_address(host)
        if _is_reserved_ip(host):
            raise ValueError("Blocked reserved IP: %s" % host)
        return
    except ValueError as exc:
        if "Blocked reserved" in str(exc):
            raise
    try:
        for res in _socket.getaddrinfo(host, None):
            ip = res[4][0]
            if _is_reserved_ip(ip):
                raise ValueError("Blocked reserved IP %s for %s" % (ip, host))
    except _socket.gaierror:
        pass


def _record(warc, target, status, headers, body, request_line=None,
            request_headers=None, ctype="application/octet-stream", ip=None):
    if warc is None:
        return
    status_line = "HTTP/1.1 %d %s" % (status, "OK" if status == 200 else "")
    head_lines = [status_line]
    for k, v in (headers or {}).items():
        head_lines.append("%s: %s" % (k, v))
    http_head = ("\r\n".join(head_lines) + "\r\n\r\n").encode("utf-8", "replace")
    kw = dict(http_head=http_head, request_line=request_line,
              request_headers=request_headers)
    if ip is not None:
        kw["ip"] = ip
    warc.write_record("response", target, body, ctype, **kw)


def xmlrpc_call(api_url, method, params, warc=None, timeout=30,
                 max_retries=5, log=print):
    """POST one XML-RPC call by hand (not xmlrpc.client.ServerProxy) so the
    exact request/response bytes are available to record in the WARC.
    Retries on HTTP 429/5xx and on a malformed (non-XML, e.g. a transient
    challenge/error page) response body, matching tapascrape's own retry
    policy for this API.
    """
    body = xmlrpc.client.dumps(params, methodname=method).encode("utf-8")
    path = api_url[api_url.index("/", api_url.index("://") + 3):]
    host = api_url[api_url.index("://") + 3:].split("/", 1)[0]
    request_line = "POST %s HTTP/1.1" % path
    request_headers = [
        ("Host", host),
        ("Content-Type", "text/xml"),
        ("User-Agent", USER_AGENT),
        ("Accept-Encoding", "identity"),
        ("Content-Length", str(len(body))),
        ("Connection", "close"),
    ]
    tries = 0
    while True:
        tries += 1
        req = urllib.request.Request(
            api_url, data=body, method="POST",
            headers={"Content-Type": "text/xml", "User-Agent": USER_AGENT, "Accept-Encoding": "identity"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                status = resp.status
                resp_headers = dict(resp.getheaders())
                resp_body = resp.read()
                try:
                    _rpc_ip = resp.fp.raw._sock.getpeername()[0]
                except Exception:
                    _rpc_ip = None
        except urllib.error.HTTPError as exc:
            _rpc_ip = None
            status = exc.code
            resp_headers = dict(exc.headers or {})
            resp_body = exc.read()
        except (OSError, TimeoutError) as exc:
            if tries >= max_retries:
                raise
            log("  %s: %r, retrying (%d/%d)" % (method, exc, tries, max_retries))
            time.sleep(min(2 ** tries, 30))
            continue

        if status == 429 or status >= 500:
            if tries >= max_retries:
                raise ApiError("%s: HTTP %d after %d tries" % (method, status, tries))
            log("  %s: HTTP %d, retrying (%d/%d)" % (method, status, tries, max_retries))
            time.sleep(min(2 ** tries, 30))
            continue

        try:
            parsed = decode(
                xmlrpc.client.loads(resp_body.decode("utf-8", "replace"))[0][0])
        except Exception as exc:
            if tries >= max_retries:
                raise ApiError("%s: malformed response after %d tries: %r"
                                % (method, tries, exc))
            log("  %s: malformed response (%r), retrying (%d/%d)"
                % (method, exc, tries, max_retries))
            time.sleep(min(2 ** tries, 30))
            continue

        _record(warc, api_url, status, resp_headers, resp_body,
                 request_line=request_line, request_headers=request_headers,
                 ctype="application/xml", ip=_rpc_ip)
        if isinstance(parsed, dict) and parsed.get("result") is False:
            raise ApiError("%s: %s" % (method, parsed.get("result_text") or "failed"))
        return parsed


def _attachment_url(att):
    if not att.get("can_view_url"):
        return None
    return att.get("url") or None


def fetch_attachment(url, warc=None, timeout=30, log=print):
    try:
        _check_public_url(url)
    except ValueError as exc:
        log("  attachment blocked (%s): %s" % (url, exc))
        return None, None
    parsed = urllib.parse.urlsplit(url)
    path = parsed.path or "/"
    if parsed.query:
        path += "?" + parsed.query
    request_line = "GET %s HTTP/1.1" % path
    req_hdrs = {"User-Agent": USER_AGENT, "Accept-Encoding": "identity"}
    request_headers = [
        ("Host", parsed.netloc),
        ("User-Agent", USER_AGENT),
        ("Accept-Encoding", "identity"),
        ("Connection", "close"),
    ]
    ip = None
    req = urllib.request.Request(url, headers=req_hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.status
            headers = dict(resp.getheaders())
            body = resp.read()
            try:
                ip = resp.fp.raw._sock.getpeername()[0]
            except Exception:
                ip = None
    except urllib.error.HTTPError as exc:
        status = exc.code
        headers = dict(exc.headers or {})
        body = exc.read()
    except (OSError, TimeoutError) as exc:
        log("  attachment fetch failed: %r" % exc)
        return None, None
    ctype = headers.get("Content-Type") or headers.get("content-type") or \
        "application/octet-stream"
    _record(warc, url, status, headers, body, request_line=request_line,
            request_headers=request_headers, ctype=ctype, ip=ip)
    return status, len(body)


def extract_outlinks(post_content):
    if not post_content:
        return []
    return sorted(set(HREF_RE.findall(post_content)))


def write_outlinks_sidecar(path, outlinks):
    with open(path, "a", encoding="utf-8") as fh:
        for url in outlinks:
            fh.write(url + "\n")


def iter_topics(api_url, forum_id, warc=None, delay=0.0, log=print):
    seen = set()
    for mode in TOPIC_MODES:
        start = 0
        while True:
            args = (str(forum_id), start, start + PAGE_SIZE - 1) + \
                ((mode,) if mode else ())
            page = xmlrpc_call(api_url, "get_topic", args, warc=warc, log=log)
            time.sleep(delay)
            raws = page.get("topics") or []
            for raw in raws:
                if raw.get("is_moved"):
                    continue
                tid = int(raw.get("real_topic_id") or raw["topic_id"])
                if tid in seen:
                    continue
                seen.add(tid)
                yield tid, raw
            start += PAGE_SIZE
            total = int(page.get("total_topic_num") or 0)
            if not raws or start >= total:
                break


def iter_posts(api_url, topic_id, warc=None, delay=0.0, log=print):
    start = 0
    while True:
        thread = xmlrpc_call(api_url, "get_thread",
                              (str(topic_id), start, start + PAGE_SIZE - 1, True),
                              warc=warc, log=log)
        time.sleep(delay)
        posts = thread.get("posts") or []
        for p in posts:
            yield p
        start += PAGE_SIZE
        total = int(thread.get("total_post_num") or 0)
        if not posts or start >= total:
            break


def archive_forum(api_url, forum_id, outlinks_path=None, warc=None,
                   delay=0.0, max_topics=None, max_posts_per_topic=None,
                   log=print):
    """Archive one sub-forum: every topic, every post, every freely-viewable
    attachment. `api_url` is the board's own `.../mobiquo/mobiquo.php`.

    `max_topics`/`max_posts_per_topic` are safety caps for testing against a
    live board without pulling an entire (possibly huge) forum; leave unset
    for a real run.
    """
    stats = {
        "forum_id": forum_id, "topics": 0, "posts": 0,
        "attachments_fetched": 0, "attachments_skipped_private": 0,
        "attachments_failed": 0, "outlinks": 0, "errors": [],
    }
    all_outlinks = set()
    topic_n = 0
    for topic_id, topic_raw in iter_topics(api_url, forum_id, warc=warc,
                                            delay=delay, log=log):
        if max_topics and topic_n >= max_topics:
            break
        topic_n += 1
        stats["topics"] += 1
        log("topic %s: %s" % (topic_id, topic_raw.get("topic_title", "")))
        post_n = 0
        try:
            for post in iter_posts(api_url, topic_id, warc=warc, delay=delay,
                                    log=log):
                if max_posts_per_topic and post_n >= max_posts_per_topic:
                    break
                post_n += 1
                stats["posts"] += 1
                content = post.get("post_content") or ""
                links = extract_outlinks(content)
                all_outlinks.update(links)
                atts = (post.get("attachments") or []) + \
                       (post.get("inlineattachments") or [])
                for att in atts:
                    url = _attachment_url(att)
                    if url is None:
                        stats["attachments_skipped_private"] += 1
                        continue
                    status, size = fetch_attachment(url, warc=warc, log=log)
                    time.sleep(delay)
                    if status == 200:
                        stats["attachments_fetched"] += 1
                    else:
                        stats["attachments_failed"] += 1
        except ApiError as exc:
            stats["errors"].append("topic %s: %s" % (topic_id, exc))
            log("  error on topic %s: %s" % (topic_id, exc))

    stats["outlinks"] = len(all_outlinks)
    if outlinks_path and all_outlinks:
        write_outlinks_sidecar(outlinks_path, sorted(all_outlinks))
    return stats


def discover_forums(api_url, warc=None, log=print):
    """Flatten get_forum's nested tree into a list of (forum_id, name,
    parent_id, is_category). Categories (sub_only) have no topics of their
    own and are excluded from the returned list but still walked for
    children.
    """
    tree = xmlrpc_call(api_url, "get_forum", (True,), warc=warc, log=log)
    out = []

    def walk(nodes, parent_id):
        for raw in nodes:
            fid = int(raw["forum_id"])
            is_category = bool(raw.get("sub_only"))
            if not is_category:
                out.append({"forum_id": fid, "name": raw.get("forum_name", ""),
                            "parent_id": parent_id, "is_category": False})
            walk(raw.get("child") or [], fid)

    walk(tree, None)
    return out


def archive_topic(api_url, forum_id, topic_id, outlinks_path=None, warc=None,
                  delay=0.0, log=print):
    """Archive one topic's posts and attachments."""
    posts = 0
    attachments = 0
    outlinks = set()
    for post in iter_posts(api_url, topic_id, warc=warc, delay=delay, log=log):
        posts += 1
        outlinks.update(extract_outlinks(post.get("post_content")))
        for att in (post.get("attachments") or []) + (post.get("inlineattachments") or []):
            u = _attachment_url(att)
            if not u:
                continue
            st, _ = fetch_attachment(u, warc=warc, log=log)
            time.sleep(delay)
            if st == 200:
                attachments += 1
    if outlinks_path and outlinks:
        write_outlinks_sidecar(outlinks_path, sorted(outlinks))
    return {"api_url": api_url, "forum_id": forum_id, "topic_id": topic_id,
            "posts": posts, "attachments": attachments,
            "outlinks": len(outlinks)}

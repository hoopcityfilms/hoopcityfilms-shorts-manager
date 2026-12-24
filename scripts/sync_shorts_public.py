#!/usr/bin/env python3
"""
HoopCityFilms.com - Daily Shorts feed auto-sync (zero secrets, $0/month).

Runs on GitHub Actions every 30 minutes (see .github/workflows/sync-shorts.yml).
Uses ONLY the Python 3 standard library and public, key-less YouTube endpoints:

  * Public channel Atom feeds (latest 15 uploads per channel, whoever uploaded them):
      https://www.youtube.com/feeds/videos.xml?channel_id=<channel_id>
  * Shorts test:  HEAD https://www.youtube.com/shorts/<id>  (no redirects followed)
        200 -> Short,  303 -> /watch -> long-form video
  * Availability / embeddability:  https://www.youtube.com/oembed?url=...&format=json
        200 -> public + embeddable,  400/401/403/404/410 -> deleted / private / not embeddable

Behaviour
  1. Load latest-shorts.json (repo root) - the rolling 60-Short library.
  2. Read both channel RSS feeds; every video ID not already in the library is a candidate.
     A candidate is added only if it is a true Short AND oEmbed returns 200.
  3. Re-verify EVERY video in the merged list with oEmbed; drop videos that are
     definitively gone (400/401/403/404/410). Transient errors (5xx, 429, timeouts,
     network errors) never drop a video.
  4. Sort newest published_at first, dedupe by id, trim to 60, write atomically.
  5. Fail safe: if fewer than MIN_VALID (8) valid Shorts remain, or both RSS feeds
     fail, latest-shorts.json is left untouched and the script exits non-zero.
  6. If the Shorts list did not change, the file is not rewritten (no timestamp churn,
     so the workflow commits only when the feed actually changed).

Optional environment overrides (for testing only):
  HCF_FEED_PATH   path to latest-shorts.json (default: <repo root>/latest-shorts.json)
"""
import json
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

CHANNELS = {
    "main": {
        "channel_id": "UCUd8qamM-t3Edn17MW0x2uQ",
        "channel_name": "HOOPCITYFILMS",
        "channel_handle": "@hoopcityfilms",
    },
    "second": {
        "channel_id": "UC0vGAVN_4R0l6UnrDQhcFCw",
        "channel_name": "HoopCityFilms 2.0",
        "channel_handle": "@hoopcityfilms2.0",
    },
}
CHANNEL_META = {
    key: {
        "channel_id": c["channel_id"],
        "label": c["channel_name"],
        "handle": c["channel_handle"],
        "subscribe_url": "https://www.youtube.com/%s?sub_confirmation=1" % c["channel_handle"],
    }
    for key, c in CHANNELS.items()
}

MAX_SHORTS = 60
MIN_VALID = 8
MAX_SHORT_SECONDS = 180  # YouTube Shorts maximum length
TIMEOUT = 20
RETRIES = 2
USER_AGENT = "Mozilla/5.0 (compatible; HoopCityFilmsShortsSync/1.0; +https://www.hoopcityfilms.com/)"

GONE_CODES = {400, 401, 403, 404, 410}  # definitive: deleted / private / invalid / not embeddable
TRANSIENT = "transient"
OK = "ok"
GONE = "gone"

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FEED_PATH = os.environ.get("HCF_FEED_PATH") or os.path.join(REPO_ROOT, "latest-shorts.json")

ATOM = "{http://www.w3.org/2005/Atom}"
YT = "{http://www.youtube.com/xml/schemas/2015}"
VIDEO_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")


def log(msg):
    print(msg, flush=True)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_opener = urllib.request.build_opener(_NoRedirect)


def http(url, method="GET", retries=None):
    """Return (status_code, headers, body). Redirects are NOT followed.
    Network errors / timeouts return (None, {}, b'')."""
    last = None
    retries = RETRIES if retries is None else retries
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, method=method, headers={
            "User-Agent": USER_AGENT,
            "Accept-Language": "en-US,en;q=0.9",
        })
        try:
            with _opener.open(req, timeout=TIMEOUT) as resp:
                return resp.status, resp.headers, resp.read()
        except urllib.error.HTTPError as e:
            # 3xx (redirect not followed) and 4xx are definitive answers; retry 5xx/429.
            if e.code >= 500 or e.code == 429:
                last = e.code
                time.sleep(1.5 * (attempt + 1))
                continue
            try:
                body = e.read()
            except Exception:
                body = b""
            return e.code, e.headers, body
        except Exception as e:  # URLError, timeout, connection reset, etc.
            last = repr(e)
            time.sleep(1.5 * (attempt + 1))
    return (last if isinstance(last, int) else None), {}, b""


def parse_time(value):
    if not value:
        return datetime.fromtimestamp(0, tz=timezone.utc)
    v = value.strip().replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(v)
    except ValueError:
        return datetime.fromtimestamp(0, tz=timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iso_z(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


FEED_RETRIES = 4  # 5 attempts per feed URL, backoff 1.5s, 3s, 4.5s, 6s


def _parse_atom_entries(body, channel_key, cid):
    """Parse a YouTube Atom feed body into entries, or None on parse/channel mismatch."""
    try:
        root = ET.fromstring(body)
    except ET.ParseError as e:
        log("WARN  RSS %s parse error: %s" % (channel_key, e))
        return None
    feed_cid = (root.findtext(YT + "channelId") or "").strip()
    if feed_cid and not cid.endswith(feed_cid):
        log("WARN  RSS %s channel mismatch: %s" % (channel_key, feed_cid))
        return None
    entries = []
    for entry in root.findall(ATOM + "entry"):
        vid = (entry.findtext(YT + "videoId") or "").strip()
        if not vid:
            continue
        entry_cid = (entry.findtext(YT + "channelId") or "").strip()
        if entry_cid and not cid.endswith(entry_cid):
            continue
        link = entry.find(ATOM + "link")
        entries.append({
            "id": vid,
            "title": (entry.findtext(ATOM + "title") or "").strip(),
            "published_at": iso_z(parse_time(entry.findtext(ATOM + "published"))),
            "channel": channel_key,
            "rss_link": link.get("href") if link is not None else "",
        })
    return entries


def fetch_publish_date(vid):
    """Publish time (UTC ISO 'Z') from the public /shorts/<id> page, or None."""
    status, _, body = http("https://www.youtube.com/shorts/%s" % urllib.request.quote(vid))
    if status != 200 or not body:
        return None
    html = body.decode("utf-8", "replace")
    m = re.search(r'"publishDate":"([^"]+)"', html) or re.search(r'itemprop="datePublished" content="([^"]+)"', html)
    if not m:
        return None
    return iso_z(parse_time(m.group(1)))


def _fetch_shorts_tab(channel_key, cid, known):
    """Fallback discovery from the public channel Shorts tab (no API key).
    The tab lists the newest Shorts with id + title but no publish time, so the
    publish time is taken from the existing library when known, otherwise read
    from the public /shorts/<id> page ("publishDate")."""
    url = "https://www.youtube.com/channel/%s/shorts" % cid
    data = None
    for page_attempt in range(3):  # YouTube occasionally serves a variant page without ytInitialData
        status, _, body = http(url, retries=FEED_RETRIES)
        if status != 200 or not body:
            log("WARN  Shorts tab %s (%s) failed: HTTP %s" % (channel_key, cid, status))
            time.sleep(2.0 * (page_attempt + 1))
            continue
        html = body.decode("utf-8", "replace")
        m = re.search(r"var ytInitialData = (\{.*?\});<\/script>", html, re.S)
        if not m:
            log("WARN  Shorts tab %s: ytInitialData not found (attempt %d)" % (channel_key, page_attempt + 1))
            time.sleep(2.0 * (page_attempt + 1))
            continue
        try:
            data = json.loads(m.group(1))
            break
        except ValueError as e:
            log("WARN  Shorts tab %s parse error: %s" % (channel_key, e))
            time.sleep(2.0 * (page_attempt + 1))
    if data is None:
        return None
    found = []

    def walk(o):
        if isinstance(o, dict):
            v = o.get("shortsLockupViewModel")
            if isinstance(v, dict):
                vid = (((v.get("onTap") or {}).get("innertubeCommand") or {})
                       .get("reelWatchEndpoint") or {}).get("videoId")
                title = ((v.get("overlayMetadata") or {}).get("primaryText") or {}).get("content") or ""
                if vid and VIDEO_ID_RE.match(vid):
                    found.append((vid, title.strip()))
            for x in o.values():
                walk(x)
        elif isinstance(o, list):
            for x in o:
                walk(x)

    walk(data)
    if not found:
        log("WARN  Shorts tab %s: no Shorts found" % channel_key)
        return None
    entries, seen = [], set()
    for vid, title in found:
        if vid in seen:
            continue
        seen.add(vid)
        published = (known.get(vid) or {}).get("published_at")
        if not published:
            published = fetch_publish_date(vid)
        if not published:
            log("HOLD  %s publish date unknown from Shorts tab - will retry next run" % vid)
            continue
        entries.append({
            "id": vid,
            "title": title,
            "published_at": published,
            "channel": channel_key,
            "rss_link": "https://www.youtube.com/shorts/%s" % vid,
        })
    return entries or None


def fetch_rss(channel_key, known=None):
    """Discover recent uploads for one channel.
    Order: channel RSS -> 'Short videos' playlist RSS (UUSH...) -> channel Shorts tab.
    YouTube's public RSS endpoints intermittently answer HTTP 503, so each feed URL
    gets extra retries and alternate public sources are tried before giving up."""
    known = known or {}
    cid = CHANNELS[channel_key]["channel_id"]
    suffix = cid[2:] if cid.startswith("UC") else cid
    sources = [
        ("RSS", "https://www.youtube.com/feeds/videos.xml?channel_id=%s" % cid),
        ("Shorts-playlist RSS", "https://www.youtube.com/feeds/videos.xml?playlist_id=UUSH%s" % suffix),
    ]
    last_status = None
    for label, url in sources:
        status, _, body = http(url, retries=FEED_RETRIES)
        if status == 200 and body:
            entries = _parse_atom_entries(body, channel_key, cid)
            if entries is not None:
                log("RSS   %-6s %d entries via %s (newest: %s)" % (channel_key, len(entries), label,
                    entries[0]["published_at"] if entries else "-"))
                return entries
        last_status = status
        log("WARN  %s %s (%s) failed: HTTP %s" % (label, channel_key, cid, status))
    entries = _fetch_shorts_tab(channel_key, cid, known)
    if entries is not None:
        log("RSS   %-6s %d entries via Shorts-tab fallback (newest: %s)" % (channel_key, len(entries),
            entries[0]["published_at"] if entries else "-"))
        return entries
    log("WARN  all discovery sources failed for %s (last RSS HTTP %s)" % (channel_key, last_status))
    return None


def check_oembed(vid):
    """OK / GONE / TRANSIENT (+ parsed json when OK)."""
    url = "https://www.youtube.com/oembed?url=https://www.youtube.com/watch?v=%s&format=json" % urllib.request.quote(vid)
    status, _, body = http(url)
    if status == 200:
        try:
            return OK, json.loads(body.decode("utf-8"))
        except Exception:
            return TRANSIENT, None
    if status in GONE_CODES:
        return GONE, status
    return TRANSIENT, status


def check_is_short(vid):
    """HEAD https://www.youtube.com/shorts/<id> without following redirects.
    Returns ('short'|'longform'|'gone'|'transient', detail)."""
    status, headers, _ = http("https://www.youtube.com/shorts/%s" % urllib.request.quote(vid), method="HEAD")
    location = (headers.get("Location") or "") if headers else ""
    if status == 200:
        return "short", status
    if status in (301, 302, 303, 307, 308):
        if "/watch" in location:
            return "longform", "%s -> %s" % (status, location)
        return TRANSIENT, "%s -> %s" % (status, location)  # e.g. consent redirect: do not classify
    if status == 404:
        return GONE, status
    return TRANSIENT, status


def fetch_duration_seconds(vid):
    """Best-effort duration from the public watch page (no API key). None if unknown."""
    for attempt in range(3):  # YouTube occasionally serves a page variant without player data
        for url in ("https://www.youtube.com/shorts/%s" % vid, "https://www.youtube.com/watch?v=%s" % vid):
            status, _, body = http(url)
            if status != 200 or not body:
                continue
            html = body.decode("utf-8", "replace")
            m = re.search(r'"videoDetails":\{"videoId":"%s".{0,600}?"lengthSeconds":"(\d+)"' % re.escape(vid), html, re.S)
            if m:
                return int(m.group(1))
        time.sleep(1.0 * (attempt + 1))
    return None


def make_entry(vid, title, channel_key, published_at, duration):
    return {
        "id": vid,
        "title": title,
        "channel": channel_key,
        "channel_label": CHANNELS[channel_key]["channel_name"],
        "published_at": published_at,
        "duration_seconds": duration,
        "url": "https://www.youtube.com/shorts/%s" % vid,
        "embed_url": "https://www.youtube.com/embed/%s?autoplay=1&rel=0&playsinline=1" % vid,
        "thumbnail_url": "https://i.ytimg.com/vi/%s/oar2.jpg" % vid,
        "thumbnail_fallback_url": "https://i.ytimg.com/vi/%s/hqdefault.jpg" % vid,
    }


def load_existing():
    if not os.path.exists(FEED_PATH):
        log("INFO  %s not found - starting from an empty library" % FEED_PATH)
        return {}, []
    with open(FEED_PATH, encoding="utf-8") as f:
        data = json.load(f)
    shorts = data.get("shorts") if isinstance(data, dict) else None
    if not isinstance(shorts, list):
        raise SystemExit("ERROR existing %s has no 'shorts' list" % FEED_PATH)
    return data, [s for s in shorts if isinstance(s, dict) and s.get("id")]


def atomic_write(path, text):
    d = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(prefix=".latest-shorts.", suffix=".tmp", dir=d)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def main():
    started = datetime.now(timezone.utc)
    existing_doc, existing = load_existing()
    log("LOAD  %d Shorts in %s" % (len(existing), FEED_PATH))

    library = {}
    for s in existing:
        library.setdefault(s["id"], dict(s))

    rss_ok = 0
    rss_by_id = {}
    for key in CHANNELS:
        entries = fetch_rss(key, library)
        if entries is None:
            continue
        rss_ok += 1
        for e in entries:
            rss_by_id.setdefault(e["id"], e)
    if rss_ok == 0:
        log("FAIL  both channel RSS feeds unavailable - leaving latest-shorts.json untouched")
        return 2

    # Refresh titles of library items that are still in the RSS window (title edits by the team).
    for vid, e in rss_by_id.items():
        if vid in library and e["title"] and library[vid].get("title") != e["title"]:
            log("TITLE %s updated: %r -> %r" % (vid, library[vid].get("title"), e["title"]))
            library[vid]["title"] = e["title"]

    # 1) Newly discovered uploads -> verify Short + public/embeddable.
    added, skipped_longform, pending = [], [], []
    for vid, e in sorted(rss_by_id.items(), key=lambda kv: kv[1]["published_at"], reverse=True):
        if vid in library:
            continue
        kind, detail = check_is_short(vid)
        if kind == "longform":
            skipped_longform.append(vid)
            log("SKIP  %s is long-form (%s): %s" % (vid, detail, e["title"][:60]))
            continue
        if kind != "short":
            pending.append(vid)
            log("HOLD  %s Shorts test inconclusive (%s) - will retry next run" % (vid, detail))
            continue
        state, info = check_oembed(vid)
        if state != OK:
            pending.append(vid)
            log("HOLD  %s oEmbed %s (%s) - not added" % (vid, state, info))
            continue
        duration = fetch_duration_seconds(vid)
        if duration is not None and duration > MAX_SHORT_SECONDS:
            skipped_longform.append(vid)
            log("SKIP  %s is %ss (> %ss)" % (vid, duration, MAX_SHORT_SECONDS))
            continue
        title = e["title"] or (info or {}).get("title") or ""
        library[vid] = make_entry(vid, title, e["channel"], e["published_at"], duration)
        added.append(vid)
        log("ADD   %s [%s] %s (%ss) %s" % (vid, e["channel"], e["published_at"], duration, title[:60]))

    # 2) Re-verify every video (newest first; only the newest MAX_SHORTS can survive anyway,
    #    but check a few extra so dropped ones can be back-filled from older library items).
    ordered = sorted(library.values(), key=lambda s: parse_time(s.get("published_at")), reverse=True)
    kept, removed, transient_kept = [], [], []
    for s in ordered:
        if len(kept) >= MAX_SHORTS:
            break
        vid = s["id"]
        state, info = check_oembed(vid)
        if state != GONE and not VIDEO_ID_RE.match(vid):
            # Malformed IDs can never play; drop unless the check was merely transient.
            state, info = GONE, "invalid id"
        if state == GONE and not VIDEO_ID_RE.match(vid) and info != "invalid id":
            info = "%s, invalid id" % info
        if state == GONE:
            removed.append(vid)
            log("DROP  %s unavailable (oEmbed HTTP %s): %s" % (vid, info, (s.get("title") or "")[:60]))
            continue
        if state == TRANSIENT:
            transient_kept.append(vid)
            log("KEEP  %s (transient oEmbed result %s - not treated as removed)" % (vid, info))
        kept.append(s)

    if len(kept) < MIN_VALID:
        log("FAIL  only %d valid Shorts (< %d) - leaving latest-shorts.json untouched" % (len(kept), MIN_VALID))
        return 3

    # 3) Final ordering / dedupe / trim (kept is already newest-first and unique).
    final, seen = [], set()
    for s in sorted(kept, key=lambda s: parse_time(s.get("published_at")), reverse=True):
        if s["id"] in seen:
            continue
        seen.add(s["id"])
        final.append(s)
    final = final[:MAX_SHORTS]

    before = [s.get("id") for s in existing]
    after = [s["id"] for s in final]
    titles_changed = any(
        s["id"] in {x["id"] for x in existing} and s.get("title") != next(x.get("title") for x in existing if x["id"] == s["id"])
        for s in final
    )
    changed = before != after or titles_changed

    counts = {"main": 0, "second": 0}
    for s in final:
        counts[s.get("channel")] = counts.get(s.get("channel"), 0) + 1

    log("RESULT kept=%d added=%d removed=%d longform_skipped=%d held=%d transient_kept=%d main=%d second=%d"
        % (len(final), len(added), len(removed), len(skipped_longform), len(pending),
           len(transient_kept), counts.get("main", 0), counts.get("second", 0)))
    if added:
        log("ADDED   " + ", ".join(added))
    if removed:
        log("REMOVED " + ", ".join(removed))

    if not changed and os.path.exists(FEED_PATH):
        log("NOCHANGE latest-shorts.json left as-is (newest: %s)" % (final[0]["published_at"] if final else "-"))
        return 0

    now_utc = datetime.now(timezone.utc).replace(microsecond=0)
    now_et = now_utc.astimezone(ZoneInfo("America/New_York"))
    hour12 = now_et.hour % 12 or 12
    doc = {
        "schema": "hcf-daily-shorts/v1",
        "generated_at_utc": now_utc.isoformat(),
        "generated_at_et": "%s %d, %d %d:%02d %s ET" % (now_et.strftime("%b"), now_et.day, now_et.year,
                                                     hour12, now_et.minute, now_et.strftime("%p")),
        "source": "YouTube public channel RSS feeds + oEmbed (no API key)",
        "filter": "public RSS upload, true Short (/shorts/<id> returns 200), oEmbed 200 (public + embeddable)",
        "channels": CHANNEL_META,
        "count": len(final),
        "counts_by_channel": counts,
        "shorts": final,
    }
    # Preserve any extra top-level keys a future schema version may add.
    for k, v in existing_doc.items():
        if k not in doc:
            doc[k] = v
    atomic_write(FEED_PATH, json.dumps(doc, ensure_ascii=False, indent=1) + "\n")
    log("WRITE %s updated (%d Shorts, newest %s) in %.1fs"
        % (FEED_PATH, len(final), final[0]["published_at"], (datetime.now(timezone.utc) - started).total_seconds()))
    return 0


if __name__ == "__main__":
    sys.exit(main())

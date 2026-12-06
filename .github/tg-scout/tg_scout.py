#!/usr/bin/env python3
"""
tg_scout.py - keep telegram_client_apps_list/README.md in sync with the Telegram
client apps that are actively developed on GitHub.

Zero third-party dependencies (Python 3.9+ stdlib only). Same idea as rom_scout.py.

Pipeline
  1. DISCOVER  a) fork networks: the most-starred forks of the official clients
                  (DrKLO/Telegram, telegramdesktop/tdesktop, TGX-Android/Telegram-X)
                  and of every GitHub repo already on the list;
               b) repo search (topics / descriptions), limited to --min-stars and
                  to repos pushed inside the activity window.
  2. IDENTIFY  The repo tree says what it is: TMessagesProj -> Android Telegram fork,
               Telegram/SourceFiles -> Telegram Desktop fork, TDLib in submodules /
               Gradle settings -> TDLib app. Platform (Android / Desktop) comes from
               the same tree (Gradle project, CMake / .sln, tdesktop layout) + topics.
  3. ACTIVITY  Newest commit on ANY branch (forks often build on a dev branch) and
               the latest GitHub release. Rows with no GitHub repo are checked on
               their public Telegram channel (t.me/s/<name>, newest post date).
  4. BASE      Telegram version the fork is based on (gradle.properties / BuildVars,
               core/version.h) compared with upstream - reported, never acted on.
  5. CLASSIFY  listed + active -> keep; listed + inactive/archived -> remove (with a
               safety cap); new client + active + stars + release/channel -> add;
               borderline -> "needs review" in the report.
  6. MERGE     Existing rows keep their exact text; only EMPTY Android / Desktop /
               Link cells are filled; new rows go in alphabetically.

Outputs (in --out): README.proposed.md, README.diff, report.md, pr-body.md,
                    candidates.json, cache.json
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import difflib
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

API = "https://api.github.com"
UA = "tg-scout/1.0 (+https://github.com/wshamroukh/telegram_client_apps_list)"
YES = "✅"

UPSTREAMS = {"android": "DrKLO/Telegram", "desktop": "telegramdesktop/tdesktop", "tdlib": "TGX-Android/Telegram-X"}
SEARCH_QUERIES = [
    "topic:telegram-client", "topic:telegram-android", "topic:telegram-desktop", "topic:tdesktop",
    "topic:telegram-fork", "topic:telegram-app", "topic:telegram-messenger", "topic:tdlib android",
    '"telegram client" in:description', '"telegram fork" in:description', '"fork of telegram" in:description',
    '"telegram desktop" in:description', '"unofficial telegram" in:description', "tdesktop in:name,description",
    "gram in:name telegram in:description,topics",
]
NOT_CLIENT_TOPICS = {"telegram-bot", "telegram-bot-api", "bot", "bots", "userbot", "telegram-userbot", "mcp",
                     "mcp-server", "bridge", "matrix", "telethon", "pyrogram", "aiogram", "library", "sdk",
                     "telegram-api", "scraper", "telegram-scraper", "mtproto", "telegram-mini-app", "twa"}
NOT_CLIENT_DESC = re.compile(
    r"\b(library|wrapper|bindings?|sdk|framework|bot\b|userbot|bridge|mcp|xposed|lsposed|module|patch(er|es)?|"
    r"proxy|vpn|downloader|scraper|backup|cloud storage|unlimited storage|drive\b|media player|video player|"
    r"music player|emacs|plugin for|extension for)", re.I)
DESKTOP_TOPICS = {"desktop", "windows", "linux", "macos", "telegram-desktop", "tdesktop", "qt", "uwp", "winui"}
ANDROID_TOPICS = {"android", "telegram-android", "android-app"}

TG_RE = re.compile(r"https?://(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)/(\+[\w-]+|joinchat/[\w-]+|s/[A-Za-z]\w{3,}|[A-Za-z][A-Za-z0-9_]{3,})", re.I)
TG_IGNORE = {"share", "s", "iv", "addstickers", "addemoji", "addtheme", "setlanguage", "proxy", "socks", "addlist",
             "durov", "telegram", "contest", "botfather", "username"}
GH_REPO_RE = re.compile(r"https?://github\.com/([A-Za-z0-9-_.]+)/([A-Za-z0-9-_.]+)", re.I)
GH_OWNER_RE = re.compile(r"https?://github\.com/([A-Za-z0-9-_.]+)/?$", re.I)
README_FILES = ["README.md", "README.MD", "readme.md", "README"]
CACHE_VER = 1


def log(*a):
    print(f"[{dt.datetime.now():%H:%M:%S}]", *a, file=sys.stderr, flush=True)


def _dt(s):
    return dt.datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None


def iso(d):
    return d.strftime("%Y-%m-%dT%H:%M:%SZ") if d else None


# ---------------------------------------------------------------- GitHub client
class QueryTooHeavy(Exception):
    pass


class GitHub:
    def __init__(self, token: str):
        self.token = token
        self._last_search = 0.0

    def _req(self, method, url, body=None, tries=6):
        data = json.dumps(body).encode() if body is not None else None
        for attempt in range(tries):
            req = urllib.request.Request(url, data=data, method=method, headers={
                "Authorization": f"Bearer {self.token}", "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28", "User-Agent": UA,
                **({"Content-Type": "application/json"} if data else {})})
            try:
                with urllib.request.urlopen(req, timeout=60) as r:
                    return json.loads(r.read().decode())
            except urllib.error.HTTPError as e:
                txt = e.read().decode(errors="replace")[:300]
                if e.code in (502, 504) and url.endswith("/graphql"):
                    if attempt >= 1:
                        raise QueryTooHeavy(f"HTTP {e.code}")
                    time.sleep(5)
                    continue
                if e.code in (403, 429) or e.code >= 500:
                    ra, reset = e.headers.get("Retry-After"), e.headers.get("X-RateLimit-Reset")
                    if ra:
                        wait = int(ra) + 1
                    elif e.headers.get("X-RateLimit-Remaining") == "0" and reset:
                        wait = max(5, int(reset) - int(time.time()) + 2)
                    else:
                        wait = min(300, 15 * (2 ** attempt))
                    log(f"HTTP {e.code} ({txt[:80]!r}) - sleeping {wait}s")
                    time.sleep(wait)
                    continue
                if e.code in (404, 422):
                    log(f"HTTP {e.code} for {url}: {txt[:120]}")
                    return None
                raise RuntimeError(f"HTTP {e.code} {url}: {txt}")
            except (urllib.error.URLError, TimeoutError) as e:
                time.sleep(10 * (attempt + 1))
        raise RuntimeError(f"giving up on {url}")

    def rest(self, path, **params):
        return self._req("GET", f"{API}{path}" + ("?" + urllib.parse.urlencode(params) if params else ""))

    def search_repos(self, q, page):
        gap = time.time() - self._last_search          # search limit: 30 req/min
        if gap < 2.2:
            time.sleep(2.2 - gap)
        self._last_search = time.time()
        return self.rest("/search/repositories", q=q, per_page=100, page=page, sort="updated", order="desc")

    def graphql(self, query):
        r = self._req("POST", f"{API}/graphql", {"query": query}) or {}
        errs = [e for e in (r.get("errors") or []) if e.get("type") != "NOT_FOUND"]
        if errs:
            log("GraphQL errors:", json.dumps(errs)[:300])
        return r.get("data") or {}


def get_token():
    tok = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if tok:
        return tok.strip()
    try:
        return subprocess.check_output(["gh", "auth", "token"], text=True, stderr=subprocess.DEVNULL).strip()
    except Exception:
        sys.exit("No token: export GITHUB_TOKEN=<classic PAT, no scopes needed> or run `gh auth login`.")


# ---------------------------------------------------------------- 1. discover
def discover(gh, listed_repos, start, end, min_stars, fork_pages):
    """{'owner/repo' (lower): {'full': 'Owner/Repo', 'via': set()}}"""
    found = {}

    def add(full, via):
        e = found.setdefault(full.lower(), {"full": full, "via": set()})
        e["via"].add(via)

    roots = list(UPSTREAMS.values()) + [r for r in listed_repos if r.lower() not in {u.lower() for u in UPSTREAMS.values()}]
    for root in roots:
        pages = fork_pages if root in UPSTREAMS.values() else 1
        n = 0
        for p in range(1, pages + 1):
            items = gh.rest(f"/repos/{root}/forks", sort="stargazers", per_page=100, page=p) or []
            for it in items:
                if it.get("stargazers_count", 0) < min_stars:
                    break
                if it.get("pushed_at") and _dt(it["pushed_at"]) >= start:
                    add(it["full_name"], f"fork of {root}"); n += 1
            if len(items) < 100 or (items and items[-1].get("stargazers_count", 0) < min_stars):
                break
        log(f"  forks of {root}: {n} active with >= {min_stars} stars")

    window = f"pushed:{iso(start)[:10]}..{iso(end)[:10]}"
    for q in SEARCH_QUERIES:
        full_q = f"{q} fork:true stars:>={min_stars} {window}"
        first = gh.search_repos(full_q, 1)
        if not first:
            continue
        items, total = list(first.get("items", [])), first.get("total_count", 0)
        for p in range(2, min(10, (total + 99) // 100) + 1):
            items += (gh.search_repos(full_q, p) or {}).get("items", [])
        for it in items:
            add(it["full_name"], f"search: {q}")
        log(f"  search {q!r}: {total} hits")
    return found


# ---------------------------------------------------------------- 2-4. inspect repos
def _blob(expr):
    return f'object(expression:{json.dumps(expr)}){{ ... on Blob {{ text }} }}'


def repo_fields():
    commit = "target{ ... on Commit { committedDate } }"
    return (
        "nameWithOwner url isArchived isFork isMirror stargazerCount description homepageUrl pushedAt "
        "owner{ __typename login } parent{ nameWithOwner } primaryLanguage{ name } "
        "repositoryTopics(first:30){ nodes{ topic{ name } } } "
        "latestRelease{ tagName publishedAt } releases{ totalCount } "
        f"defaultBranchRef{{ name {commit} }} "
        f'refs(refPrefix:"refs/heads/", first:5, orderBy:{{field:TAG_COMMIT_DATE, direction:DESC}}){{ nodes{{ name {commit} }} }} '
        'root: object(expression:"HEAD:"){ ... on Tree { entries { name type } } } '
        'tg: object(expression:"HEAD:Telegram"){ ... on Tree { entries { name } } } '
        f'gm: {_blob("HEAD:.gitmodules")} gp: {_blob("HEAD:gradle.properties")} '
        f'sg: {_blob("HEAD:settings.gradle")} sk: {_blob("HEAD:settings.gradle.kts")} '
        f'bv: {_blob("HEAD:TMessagesProj/src/main/java/org/telegram/messenger/BuildVars.java")} '
        f'vh: {_blob("HEAD:Telegram/SourceFiles/core/version.h")} '
        + " ".join(f"r{i}: {_blob('HEAD:' + f)}" for i, f in enumerate(README_FILES)))


def fetch_repos(gh, fulls, batch=4):
    """GraphQL in small aliased batches; {full.lower(): node or None}."""
    out = {}

    def run(chunk):
        parts = []
        for j, full in enumerate(chunk):
            o, n = full.split("/", 1)
            parts.append(f"x{j}: repository(owner:{json.dumps(o)}, name:{json.dumps(n)}){{ {repo_fields()} }}")
        try:
            d = gh.graphql("query{ " + " ".join(parts) + " }")
        except QueryTooHeavy:
            if len(chunk) > 1:
                for f in chunk:
                    run([f])
            else:
                out[chunk[0].lower()] = {"_error": "GitHub timed out"}
            return
        for j, full in enumerate(chunk):
            out[full.lower()] = d.get(f"x{j}")

    for i in range(0, len(fulls), batch):
        run(fulls[i:i + batch])
    return out


def _txt(node, k):
    return ((node or {}).get(k) or {}).get("text") or ""


VER_RE = [re.compile(r'APP_VERSION_NAME\s*=\s*"?(\d+\.\d+(?:\.\d+)?)'),
          re.compile(r'BUILD_VERSION_STRING\s*=\s*"(\d+\.\d+(?:\.\d+)?)'),
          re.compile(r'AppVersionStr\s*=\s*"(\d+\.\d+(?:\.\d+)?)')]


def analyse(node):
    """What the repo is, which platforms, base Telegram version, activity."""
    root = {e["name"] for e in ((node.get("root") or {}).get("entries") or [])}
    rootl = {n.lower() for n in root}
    tgdir = {e["name"] for e in ((node.get("tg") or {}).get("entries") or [])}
    topics = {t["topic"]["name"].lower() for t in (node.get("repositoryTopics") or {}).get("nodes", [])}
    lang = ((node.get("primaryLanguage") or {}).get("name") or "").lower()
    desc = (node.get("description") or "").lower()
    build_txt = (_txt(node, "gm") + _txt(node, "sg") + _txt(node, "sk")).lower()

    kind = None
    if any(n.startswith("TMessagesProj") for n in root):
        kind = "Telegram Android fork"
    elif "SourceFiles" in tgdir:
        kind = "Telegram Desktop fork"
    elif re.search(r"tdlib|drinkless|/td\.git|tdlib/td", build_txt) or {"tdlib", "td"} & rootl:
        kind = "TDLib app"
    elif topics & {"telegram-client", "telegram-android", "telegram-desktop", "tdesktop", "telegram-fork",
                   "telegram-app", "tdlib"} or "telegram" in desc:
        kind = "Telegram app (by topic/description)"

    gradle = bool({"gradlew", "settings.gradle", "settings.gradle.kts"} & rootl)
    android = kind == "Telegram Android fork" or gradle or bool(topics & ANDROID_TOPICS)
    desktop = (kind == "Telegram Desktop fork" or bool({"cmakelists.txt"} & rootl) or
               any(n.endswith(".sln") for n in rootl) or bool(topics & DESKTOP_TOPICS) or
               ("compose-multiplatform" in topics and bool(topics & DESKTOP_TOPICS)))
    if kind == "Telegram Android fork" and not topics & DESKTOP_TOPICS:
        desktop = False                          # DrKLO tree has native CMake under jni, not a desktop app
    if kind == "Telegram Desktop fork":
        android = bool(topics & ANDROID_TOPICS)
    strong_kind = kind in ("Telegram Android fork", "Telegram Desktop fork", "TDLib app")
    not_client = (bool(topics & NOT_CLIENT_TOPICS) or bool(NOT_CLIENT_DESC.search(desc))) and \
        kind not in ("Telegram Android fork", "Telegram Desktop fork")
    ios = "ios" in topics or bool(re.search(r"(^|[-_ ])ios($|[-_ ])", node["nameWithOwner"].split("/")[1], re.I)) or \
        any(n.endswith(".xcodeproj") or n.endswith(".xcworkspace") for n in rootl) or \
        ({"submodules", "telegram"} <= rootl and "build" in rootl and not gradle)
    if lang in ("python", "go", "javascript", "typescript", "php", "rust") and kind and kind.startswith("Telegram app") \
            and not (android or desktop):
        not_client = True

    base = None
    for k in ("gp", "bv", "vh"):
        for rx in VER_RE:
            m = rx.search(_txt(node, k))
            if m:
                base = m.group(1); break
        if base:
            break

    dates = []
    for r in ((node.get("refs") or {}).get("nodes") or []) + [node.get("defaultBranchRef") or {}]:
        c = (r.get("target") or {}).get("committedDate")
        if c:
            dates.append((_dt(c), r["name"]))
    lc = max(dates) if dates else None
    rel = node.get("latestRelease") or {}
    texts = [node.get("description") or "", node.get("homepageUrl") or ""] + \
            [_txt(node, f"r{i}") for i in range(len(README_FILES))]
    return {
        "full": node["nameWithOwner"], "url": node["url"], "ownerType": (node.get("owner") or {}).get("__typename"),
        "archived": node.get("isArchived"), "fork": node.get("isFork"), "mirror": node.get("isMirror"),
        "parent": (node.get("parent") or {}).get("nameWithOwner"), "stars": node.get("stargazerCount", 0),
        "description": node.get("description") or "", "topics": sorted(topics), "language": lang,
        "kind": kind, "notClient": not_client, "ios": ios, "pushedAt": node.get("pushedAt"), "android": android, "desktop": desktop, "base": base,
        "lastCommit": iso(lc[0]) if lc else None, "lastCommitBranch": lc[1] if lc else None,
        "release": rel.get("tagName"), "releaseDate": rel.get("publishedAt"),
        "releases": (node.get("releases") or {}).get("totalCount", 0),
        "links": extract_links(texts, node.get("homepageUrl") or ""),
    }


def extract_links(texts, website):
    tg, seen = [], set()
    for t in texts:
        for m in TG_RE.finditer(t or ""):
            h = m.group(1)
            h = h[2:] if h.lower().startswith("s/") else h
            if h.lower() in TG_IGNORE or h.lower().endswith("bot"):
                continue
            u = f"https://t.me/{h}"
            if u.lower() not in seen:
                seen.add(u.lower()); tg.append(u)
    out = tg[:3]
    w = (website or "").strip()
    if w and "github.com" not in w.lower() and "t.me" not in w.lower():
        out.append(("https://" + w if not w.startswith("http") else w).rstrip("/"))
    return out


def channel_last_post(handle):
    """Newest post date of a public Telegram channel (web preview), or None."""
    if handle.startswith("+") or handle.lower().startswith("joinchat"):
        return None
    url = f"https://t.me/s/{handle}"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (tg-scout)"})
        with urllib.request.urlopen(req, timeout=30) as r:
            html = r.read().decode(errors="replace")
    except Exception as e:
        log(f"  t.me/{handle}: {e}")
        return None
    ds = [_dt(x) for x in re.findall(r'<time[^>]*datetime="([^"]+)"', html)]
    ds = [d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc) for d in ds if d]
    return iso(max(ds).astimezone(dt.timezone.utc)) if ds else None


def vtuple(v):
    return tuple(int(x) for x in v.split(".")) if v else None


# ---------------------------------------------------------------- README parse / merge
def split_row(line):
    if "|" not in line:
        return None
    body = line.strip()
    outer = body.startswith("|")
    cells = [c.strip() for c in body.strip("|").split("|")] if outer else [c.strip() for c in body.split("|")]
    return outer, cells


URL_RE = re.compile(r"https?://[^\s,<>\"')\]]+")


def site_key(u):
    """'https://www.Foo.org/' -> 'foo.org' (non-GitHub, non-Telegram links only)."""
    h = re.sub(r"^https?://(www\.)?", "", u.strip().lower()).rstrip("/")
    return None if h.startswith(("github.com", "t.me", "telegram.me")) or not h else h


def channel_keys(links):
    return {m.group(1).lower() for m in TG_RE.finditer(" ".join(links))
            if not m.group(1).startswith("+") and m.group(1).lower() not in TG_IGNORE}


SUFFIXES = ("desktop", "android", "flatpak", "ios", "app", "client", "classic", "foss", "neo", "official", "messenger")


def norm(name):
    """'Nagram X Turbo' -> 'nagramxturbo', 'kotatogram-desktop' -> 'kotatogram', 'Nicegram-Android' -> 'nicegram'."""
    s = re.sub(r"[^a-z0-9]", "", (name or "").lower())
    for _ in range(2):
        for suf in SUFFIXES:
            if s.endswith(suf) and len(s) - len(suf) >= 4:
                s = s[:-len(suf)]
    return s


def parse_readme(text):
    lines = text.splitlines()
    head = None
    for i, l in enumerate(lines):
        r = split_row(l)
        if r and any(re.fullmatch(r"links?", c, re.I) for c in r[1]):
            head = i; break
    if head is None:
        sys.exit("Safety stop: no table header with a 'Link' column found in README.")
    outer, hcells = split_row(lines[head])
    cols = {c.lower(): k for k, c in enumerate(hcells)}
    ci = {"name": 0, "link": next(k for c, k in cols.items() if c.startswith("link")),
          "android": cols.get("android"), "desktop": cols.get("desktop")}
    rows, i = [], head + 2
    while i < len(lines):
        r = split_row(lines[i])
        if not r or not lines[i].strip():
            break
        cells = r[1] + [""] * (len(hcells) - len(r[1]))
        links = cells[ci["link"]]
        urls = URL_RE.findall(links)
        gh = [f"{m.group(1)}/{re.sub(r'.git$', '', m.group(2))}" for m in GH_REPO_RE.finditer(links)]
        rows.append({"line": i, "cells": cells, "name": cells[0], "links": links, "repos": gh,
                     "repo": gh[0] if gh else None, "channels": [m.group(1) for m in TG_RE.finditer(links)],
                     "chanKeys": channel_keys(urls), "sites": {k for k in map(site_key, urls) if k},
                     "norm": norm(cells[0]),
                     "android": ci["android"] is not None and bool(cells[ci["android"]].strip()),
                     "desktop": ci["desktop"] is not None and bool(cells[ci["desktop"]].strip()),
                     "key": (gh[0].lower() if gh else "name:" + cells[0].lower())})
        i += 1
    return {"lines": lines, "head": head, "outer": outer, "ncols": len(hcells), "ci": ci,
            "first": head + 2, "end": i, "rows": rows}


def render(t, cells):
    row = " | ".join(cells).replace("|  |", "| |").replace("|  |", "| |")
    return f"| {row} |" if t["outer"] else row


def row_cells(t, name, android, desktop, links):
    c = [""] * t["ncols"]
    c[0] = re.sub(r"[|<>]", "", name).strip()
    c[t["ci"]["link"]] = ", ".join(dict.fromkeys(u.replace("|", "%7C") for u in links))
    if t["ci"]["android"] is not None:
        c[t["ci"]["android"]] = YES if android else ""
    if t["ci"]["desktop"] is not None:
        c[t["ci"]["desktop"]] = YES if desktop else ""
    return c


def merge(text, t, remove, edits, new_entries):
    """edits: row key -> {'replace': {old: new}, 'prepend': [urls], 'append': [urls],
                          'set': {'android','desktop'}, 'fill': {'android','desktop'} (only if no platform set)}"""
    lines = list(t["lines"])
    kept = []
    for r in t["rows"]:
        if r["key"] in remove:
            continue
        cells, e = list(r["cells"]), edits.get(r["key"]) or {}
        li = t["ci"]["link"]
        link = cells[li]
        for old, new in (e.get("replace") or {}).items():
            link = re.sub(re.escape(old) + r"(?![\w.-])", new, link, flags=re.I)
        have = {u.lower().rstrip("/") for u in URL_RE.findall(link)}
        pre = [u for u in e.get("prepend", []) if u.lower().rstrip("/") not in have]
        have |= {u.lower().rstrip("/") for u in pre}
        app = [u for u in e.get("append", []) if u.lower().rstrip("/") not in have]
        link = ", ".join([*pre, *([link] if link.strip() else []), *app])
        cells[li] = link
        pcols = {c: t["ci"][c] for c in ("android", "desktop") if t["ci"][c] is not None}
        no_platform = not any(cells[k].strip() for k in pcols.values())
        for c, k in pcols.items():
            if not cells[k].strip() and (c in e.get("set", set()) or (no_platform and c in e.get("fill", set()))):
                cells[k] = YES
        kept.append((r["name"], render(t, cells) if cells != r["cells"] else lines[r["line"]]))
    incoming = sorted(((e["name"], render(t, row_cells(t, e["name"], e["android"], e["desktop"],
                        e["rowLinks"]))) for e in new_entries), key=lambda x: x[0].casefold())
    body = []
    for name, line in kept:
        while incoming and incoming[0][0].casefold() < name.casefold():
            body.append(incoming.pop(0)[1])
        body.append(line)
    body += [x[1] for x in incoming]
    out = lines[:t["first"]] + body + lines[t["end"]:]
    return "\n".join(out) + ("\n" if text.endswith("\n") else "")


def clean_name(repo_name, owner):
    n = repo_name
    if n.lower() in ("telegram", "telegramandroid", "telegram-android", "android", "tdesktop", "app", "client", "desktop"):
        n = owner
    n = re.sub(r"[-_ ]?(android|desktop|app)$", "", n, flags=re.I) or n
    return re.sub(r"[|<>`*\[\]]", "", n)[:40]


def read_list(path):
    if not path or not os.path.exists(path):
        return set()
    return {l.split("#")[0].strip().lower() for l in open(path) if l.split("#")[0].strip()}


def denied(full, deny):
    f = full.lower()
    return f in deny or f"{f.split('/')[0]}/*" in deny


# ---------------------------------------------------------------- classify
STRONG = ("Telegram Android fork", "Telegram Desktop fork", "TDLib app")
CLIENTISH = re.compile(r"client|messenger|fork|unofficial|third[- ]party|telegram x|alternative", re.I)


def last_activity(v):
    ds = [d for d in (v.get("lastCommit"), v.get("releaseDate")) if d]
    return max(ds) if ds else None


def usable(v, cut):
    """A repo that is a live client build (used for siblings / links, before star checks)."""
    la = last_activity(v)
    return bool(v.get("kind") in STRONG and not v.get("notClient") and not v.get("archived") and not v.get("ios")
                and (v.get("android") or v.get("desktop")) and la and _dt(la) >= cut)


def classify(v, days, now, accept_stars, allow, deny):
    cut = now - dt.timedelta(days=days)
    last = last_activity(v)
    seen = f"last commit {(v.get('lastCommit') or '-')[:10]}" + \
           (f", release {v['release']} {v['releaseDate'][:10]}" if v.get("releaseDate") else ", no releases")
    if denied(v["full"], deny):
        return "REJECT", "denylisted"
    if v["full"].lower() in allow:
        return ("ACCEPT", f"allowlisted; {seen}") if last and _dt(last) >= cut else ("REJECT", f"allowlisted but inactive; {seen}")
    if v.get("archived") or v.get("mirror"):
        return "REJECT", "archived / mirror"
    if not last or _dt(last) < cut:
        return "REJECT", f"inactive: {seen}"
    if v.get("ios"):
        return "REJECT", "iOS app (not tracked)"
    if v.get("notClient") or not v.get("kind"):
        return "REJECT", "not a client app (library / bot / tool / player / proxy / module)"
    if not (v.get("android") or v.get("desktop")):
        return "REJECT", "platform not detected"
    distributed = v.get("releases", 0) > 0 or any("t.me/" in l for l in v.get("links", []))
    if not distributed:
        return "REJECT", "no releases and no Telegram channel (personal build?)"
    if v["kind"] not in STRONG:
        if v["stars"] >= accept_stars:
            return "REVIEW", f"identified only by topic/description; {v['stars']} stars; {seen}"
        return "REJECT", "identified only by topic/description, few stars"
    if v["kind"] == "TDLib app" and not CLIENTISH.search(v.get("description", "")):
        return "REVIEW", f"TDLib app - description does not say it is a client; {v['stars']} stars; {seen}"
    if v["stars"] >= accept_stars:
        return "ACCEPT", f"{v['kind']}; {v['stars']} stars; {seen}"
    return "REVIEW", f"{v['kind']}; {v['stars']} stars (< {accept_stars}); {seen}"


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--readme", default="README.md")
    ap.add_argument("--out", default="tg-scout-out")
    ap.add_argument("--days", type=int, default=90, help="activity window (commits / releases / channel posts)")
    ap.add_argument("--min-stars", type=int, default=50, help="stars a new repo needs to be looked at")
    ap.add_argument("--accept-stars", type=int, default=150, help="stars a new repo needs to be added without review")
    ap.add_argument("--fork-pages", type=int, default=3, help="pages (x100, by stars) of upstream forks to read")
    ap.add_argument("--deny", default=".github/tg-scout/denylist.txt")
    ap.add_argument("--allow", default=".github/tg-scout/allowlist.txt")
    ap.add_argument("--cache-hours", type=float, default=20)
    ap.add_argument("--no-remove", action="store_true")
    ap.add_argument("--max-remove-pct", type=float, default=20)
    ap.add_argument("--no-fill", action="store_true", help="never change existing rows (links / platforms)")
    ap.add_argument("--write", action="store_true")
    a = ap.parse_args()

    now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
    cut = now - dt.timedelta(days=a.days)
    os.makedirs(a.out, exist_ok=True)
    readme = open(a.readme, encoding="utf-8").read()
    t = parse_readme(readme)
    rows = t["rows"]
    if len(rows) < 10:
        sys.exit(f"Safety stop: only {len(rows)} rows parsed from {a.readme}.")
    deny, allow = read_list(a.deny), read_list(a.allow)
    listed = {r["repo"].lower() for r in rows if r["repo"]}
    official = {u.lower() for u in UPSTREAMS.values()}
    log(f"{len(rows)} listed apps ({len(listed)} with a GitHub repo)")

    gh = GitHub(get_token())
    log(f"Discovering repos active in the last {a.days} days ...")
    found = discover(gh, sorted({r["repo"] for r in rows if r["repo"]}), cut, now, a.min_stars, a.fork_pages)
    for x in allow:
        found.setdefault(x, {"full": x, "via": {"allowlist"}})
    new_keys = [k for k in found if k not in listed and not denied(k, deny)]
    log(f"{len(found)} repos found, {len(new_keys)} not on the list yet")

    cache_path = os.path.join(a.out, "cache.json")
    cache = json.load(open(cache_path)) if os.path.exists(cache_path) else {}
    want = sorted(set(listed) | set(new_keys) | official)
    fulls = {k: found.get(k, {}).get("full") or next((r["repo"] for r in rows if r["repo"] and r["repo"].lower() == k), None)
             or next(u for u in UPSTREAMS.values() if u.lower() == k) for k in want}
    todo = [k for k in want if not (cache.get(k, {}).get("_ver") == CACHE_VER and
                                    time.time() - cache[k]["_t"] < a.cache_hours * 3600)]
    log(f"Inspecting {len(todo)} repos ({len(want) - len(todo)} from cache) ...")
    chunks = [todo[i:i + 20] for i in range(0, len(todo), 20)]
    with cf.ThreadPoolExecutor(3) as ex:
        for res in ex.map(lambda c: fetch_repos(gh, [fulls[k] for k in c]), chunks):
            for k, node in res.items():
                if node and not node.get("_error"):
                    cache[k] = {"_t": time.time(), "_ver": CACHE_VER, "v": analyse(node)}
                else:
                    cache[k] = {"_t": 0, "_ver": CACHE_VER, "v": {"full": fulls.get(k, k),
                                "error": (node or {}).get("_error") or "repository not found (renamed, moved or deleted?)"}}
    json.dump(cache, open(cache_path, "w"))
    results = {k: cache[k]["v"] for k in want if k in cache}

    upstream = {p: vtuple(results.get(u.lower(), {}).get("base")) for p, u in UPSTREAMS.items() if p != "tdlib"}
    log(f"Upstream Telegram versions: { {p: '.'.join(map(str, v)) if v else '?' for p, v in upstream.items()} }")

    def base_note(v):
        b = vtuple(v.get("base"))
        if not b or v.get("kind") not in ("Telegram Android fork", "Telegram Desktop fork"):
            return v.get("base") or "-"
        up = upstream.get("desktop" if v["kind"] == "Telegram Desktop fork" else "android")
        if not up:
            return v["base"]
        if b[0] < up[0] - 2:
            return f"{v['base']} (app's own version)"
        return v["base"] + ("" if b[:2] >= up[:2] else f" (upstream {'.'.join(map(str, up))})")

    edits, remove = {}, set()
    E = lambda key: edits.setdefault(key, {"replace": {}, "prepend": [], "append": [], "set": set(), "fill": set()})
    changes = []          # (app, change) for the report

    # ---- which repos are already on the list (also under their new name after a rename)
    resolved_listed = {}
    for r in rows:
        if r["repo"]:
            v = results.get(r["repo"].lower()) or {}
            if v.get("full"):
                resolved_listed[v["full"].lower()] = r
            resolved_listed[r["repo"].lower()] = r
    owner_rows = {}
    for r in rows:
        for full in ([r["repo"]] if r["repo"] else []):
            owner_rows.setdefault(full.split("/")[0].lower(), r)
            v = results.get(full.lower()) or {}
            if v.get("full"):
                owner_rows.setdefault(v["full"].split("/")[0].lower(), r)

    # ---- new repos: same app as a listed row?  sibling (other platform)?  variant?  or really new
    variants, linked_rows, cand = [], set(), []
    fam = {r["norm"]: r for r in rows if len(r["norm"]) >= 5 and r["norm"] not in ("telegram",)}
    for k in sorted(new_keys):
        v = results.get(k)
        if not v or v.get("error") or k in resolved_listed or v["full"].lower() in resolved_listed:
            continue
        v["via"] = ", ".join(sorted(found.get(k, {}).get("via", [])))[:120]
        vch, vsites, vn = channel_keys(v.get("links", [])), {s for s in map(site_key, v.get("links", [])) if s}, norm(v["full"].split("/")[1])
        owner = v["full"].split("/")[0].lower()
        def related(r):                      # name alike, or shared homepage, or shared channel + similar name
            close = vn and r["norm"] and (vn.startswith(r["norm"]) or r["norm"].startswith(vn))
            return (vn and vn == r["norm"]) or bool(vsites & r["sites"]) or (bool(vch & r["chanKeys"]) and close)
        same = next((r for r in rows if not r["repo"] and related(r)), None)       # channel / website-only rows
        sib = owner_rows.get(owner)                                                 # same GitHub owner as a listed repo
        r = same or sib
        if r is not None:
            if not usable(v, cut):
                continue
            key = r["key"]
            if not r["repo"] and key not in linked_rows:          # channel / website row -> give it its repo
                E(key)["prepend"].append(v["url"]); linked_rows.add(key)
                E(key)["fill"] |= {p for p in ("android", "desktop") if v.get(p)}
                r["linkedRepo"] = v
                changes.append((r["name"], f"linked GitHub repo [{v['full']}]({v['url']})"))
            else:                                                   # sibling repo of a listed app
                newp = [p for p in ("android", "desktop") if v.get(p) and not r[p]]
                if newp:
                    E(key)["set"] |= set(newp); E(key)["append"].append(v["url"])
                    changes.append((r["name"], f"{' & '.join(p.title() for p in newp)} ✅ from [{v['full']}]({v['url']})"))
                else:
                    variants.append({**v, "of": r["name"]})
            continue
        generic = vn in ("telegram", "tdesktop", "telegramx", "messenger") or len(vn) < 5
        fr = None if generic else next((f for n, f in fam.items() if vn.startswith(n) or n.startswith(vn)), None)
        if fr is not None:
            if usable(v, cut) and v["stars"] >= a.min_stars:
                variants.append({**v, "of": fr["name"]})
            continue
        cand.append(v)

    # ---- classify the really-new ones; merge same-owner repos into one row
    adds, review = [], []
    for v in cand:
        status, v["why"] = classify(v, a.days, now, a.accept_stars, allow, deny)
        (adds if status == "ACCEPT" else review if status == "REVIEW" else []).append(v)
    by_owner = {}
    for v in sorted(adds, key=lambda x: -x["stars"]):
        o = v["full"].split("/")[0].lower()
        if o in by_owner or any(norm(x["full"].split("/")[1]) == norm(v["full"].split("/")[1]) for x in by_owner.values()):
            (by_owner.get(o) or v).setdefault("extra", []).append(v) if o in by_owner else variants.append({**v, "of": "another new app"})
            continue
        by_owner[o] = v
    for v in cand:                                   # lower-star sibling builds (e.g. org/desktop next to org/android)
        o = v["full"].split("/")[0].lower()
        if o in by_owner and v is not by_owner[o] and usable(v, cut) and v not in by_owner[o].get("extra", []):
            by_owner[o].setdefault("extra", []).append(v)
            if v in review:
                review.remove(v)
    adds = list(by_owner.values())
    for v in adds:
        allv = [v] + v.get("extra", [])
        v["android"], v["desktop"] = any(x.get("android") for x in allv), any(x.get("desktop") for x in allv)
        v["name"] = clean_name(v["full"].split("/")[1], v["full"].split("/")[0])
        v["rowLinks"] = [x["url"] for x in allv] + [l for x in allv for l in x.get("links", [])]
        v["siblings"] = ", ".join(x["full"] for x in v.get("extra", []))

    # ---- listed rows: renames, activity, removals
    buckets = {k: [] for k in ("KEEP", "REMOVE", "STALE", "BROKEN", "CHANNEL", "UNCHECKED")}
    for r in rows:
        ent = {"name": r["name"], "key": r["key"], "repo": r["repo"]}
        v = (results.get(r["repo"].lower()) if r["repo"] else None) or r.get("linkedRepo")
        if r["repo"] and (not v or v.get("error")):
            ent["why"] = (v or {}).get("error", "not inspected"); buckets["BROKEN"].append(ent); continue
        posts = {h: channel_last_post(h) for h in r["channels"]} if r["channels"] else {}
        known = [p for p in posts.values() if p]
        chan_last = max(known) if known else None
        if v:
            ent.update({k2: v[k2] for k2 in ("full", "android", "desktop", "kind", "base", "lastCommit", "lastCommitBranch",
                                               "release", "releaseDate", "stars") if k2 in v})
            if r["repo"] and v["full"].lower() != r["repo"].lower():
                E(r["key"])["replace"][f"https://github.com/{r['repo']}"] = f"https://github.com/{v['full']}"
                changes.append((r["name"], f"repo moved: {r['repo']} → [{v['full']}]({v['url']})"))
            if v.get("kind") in STRONG:
                E(r["key"])["fill"] |= {p for p in ("android", "desktop") if v.get(p)}
            notes = []
            if r["android"] and not r["desktop"] and v.get("kind") == "Telegram Desktop fork":
                notes.append("listed as Android only, but the repo is a Desktop fork")
            if r["desktop"] and not r["android"] and v.get("kind") == "Telegram Android fork":
                notes.append("listed as Desktop only, but the repo is an Android fork")
            ent["note"] = "; ".join(notes)
            la = last_activity(v)
            if r["repo"] and r["repo"].lower() in official | allow:
                ent["why"] = "allowlisted / official"; buckets["KEEP"].append(ent)
            elif la and _dt(la) >= cut:
                ent["why"] = "active"; buckets["KEEP"].append(ent)
            elif chan_last and _dt(chan_last) >= cut:
                ent["why"] = (f"repo archived" if v.get("archived") else f"repo quiet since {(la or '-')[:10]}") + \
                             f" but Telegram channel active ({chan_last[:10]})"
                buckets["STALE"].append(ent)
            elif v.get("pushedAt") and _dt(v["pushedAt"]) >= cut and not v.get("archived"):
                ent["why"] = f"no commit/release since {(la or '-')[:10]} but pushed {v['pushedAt'][:10]}"
                buckets["STALE"].append(ent)
            elif v.get("archived"):
                ent["why"] = "repository archived" + (f"; channel last post {chan_last[:10]}" if chan_last else "")
                buckets["REMOVE"].append(ent)
            else:
                ent["why"] = f"inactive: no commit or release since {(la or '-')[:10]}" + \
                             (f"; channel last post {chan_last[:10]}" if chan_last else "")
                buckets["REMOVE"].append(ent)
        elif r["channels"]:
            ent["channels"] = posts
            if not known:
                ent["why"] = "channel not readable - left as is"; buckets["UNCHECKED"].append(ent)
            elif _dt(chan_last) < now - dt.timedelta(days=2 * a.days):
                ent["why"] = f"Telegram channel silent since {chan_last[:10]}"; buckets["REMOVE"].append(ent)
            else:
                ent["why"] = f"Telegram channel active ({chan_last[:10]})"; buckets["CHANNEL"].append(ent)
        else:
            ent["why"] = "website only - not checked"; buckets["UNCHECKED"].append(ent)

    removal_note = ""
    if buckets["REMOVE"] and (a.no_remove or len(buckets["REMOVE"]) > len(rows) * a.max_remove_pct / 100):
        removal_note = (f"**Removals skipped:** {len(buckets['REMOVE'])} apps would be removed "
                        + ("but --no-remove is set." if a.no_remove else f"- more than {a.max_remove_pct:g}% of the list; check this run."))
    else:
        remove = {e["key"] for e in buckets["REMOVE"]}
    if a.no_fill:
        edits = {}
    proposed = merge(readme, t, remove, edits, adds)
    if len(parse_readme(proposed)["rows"]) < len(rows) * 0.5:
        sys.exit("Safety stop: the proposed README would lose more than half of its rows.")
    open(os.path.join(a.out, "README.proposed.md"), "w", encoding="utf-8").write(proposed)
    diff = "".join(difflib.unified_diff(readme.splitlines(True), proposed.splitlines(True), "README.md", "README.proposed.md"))
    open(os.path.join(a.out, "README.diff"), "w", encoding="utf-8").write(diff)
    json.dump({"listed": {e["key"]: e for b in buckets.values() for e in b}, "added": adds, "review": review,
               "variants": variants, "repos": results}, open(os.path.join(a.out, "candidates.json"), "w"),
              indent=1, sort_keys=True, default=str)

    def tbl(items, cols):
        if not items:
            return "_none_\n"
        s = "| " + " | ".join(c[0] for c in cols) + " |\n|" + "---|" * len(cols) + "\n"
        for v in sorted(items, key=lambda x: (x.get("name") or x.get("full") or "").lower()):
            s += "| " + " | ".join(str(c[1](v)).replace("|", "/").replace("\n", " ") for c in cols) + " |\n"
        return s
    plat = ("Platform", lambda v: "/".join(p for p, f in (("Android", v.get("android")), ("Desktop", v.get("desktop"))) if f) or "?")
    repo = ("Repo", lambda v: f"[{v['full']}](https://github.com/{v['full']})" if v.get("full") else "-")
    name = ("App", lambda v: v.get("name") or "-")
    kind = ("Type", lambda v: v.get("kind") or "-")
    stars = ("Stars", lambda v: v.get("stars", "-"))
    base = ("Telegram base", base_note)
    act = ("Last commit / release", lambda v: f"{(v.get('lastCommit') or '-')[:10]} ({v.get('lastCommitBranch') or '-'}) / "
           f"{(v.get('release') or '-')} {(v.get('releaseDate') or '')[:10]}")
    why = ("Why", lambda v: v.get("why", ""))
    note = ("Note", lambda v: v.get("note") or "")
    links = ("Links", lambda v: ", ".join(v.get("links", [])))
    sibs = ("Also", lambda v: v.get("siblings") or "")
    of = ("Looks like a build of", lambda v: v.get("of", ""))
    upv = lambda p: '.'.join(map(str, upstream[p])) if upstream.get(p) else '?'
    head = [f"# Telegram client scout - {now:%Y-%m-%d %H:%M} UTC\n",
            f"Activity window: {a.days} days. New repos need >= {a.min_stars} stars to be looked at, "
            f">= {a.accept_stars} to be added without review. Upstream: Android {upv('android')}, Desktop {upv('desktop')}. "
            f"Repos inspected: {len(results)}.\n" + (f"\n{removal_note}\n" if removal_note else "")]
    body = [f"\n## Added ({len(adds)})\n", tbl(adds, [repo, plat, kind, stars, base, act, sibs, links]),
            f"\n## Updated rows ({len(changes)})\n",
            ("".join(f"- **{n}**: {c}\n" for n, c in changes) if changes else "_none_\n"),
            f"\n## {'Would be removed (skipped)' if removal_note else 'Removed'} ({len(buckets['REMOVE'])})\n",
            tbl(buckets["REMOVE"], [name, repo, why]),
            f"\n## Kept - repo quiet but still alive ({len(buckets['STALE'])})\n", tbl(buckets["STALE"], [name, repo, why]),
            f"\n## Broken links - please fix ({len(buckets['BROKEN'])})\n", tbl(buckets["BROKEN"], [name, repo, why]),
            f"\n## Needs human review: possible new clients ({len(review)})\n", tbl(review, [repo, plat, stars, base, why, links]),
            f"\n## Variants / builds of listed apps - not added ({len(variants)})\n", tbl(variants, [repo, plat, stars, of]),
            f"\n## Listed apps on GitHub ({len(buckets['KEEP'])})\n", tbl(buckets["KEEP"], [name, plat, base, act, why, note]),
            f"\n## Listed apps checked on Telegram ({len(buckets['CHANNEL'])})\n", tbl(buckets["CHANNEL"], [name, why]),
            f"\n## Not checked ({len(buckets['UNCHECKED'])})\n", tbl(buckets["UNCHECKED"], [name, why])]
    report = "".join(head + body)
    open(os.path.join(a.out, "report.md"), "w", encoding="utf-8").write(report)
    pr = report if len(report) < 60000 else report[:60000] + "\n\n_Truncated - full report in the workflow artifact._\n"
    open(os.path.join(a.out, "pr-body.md"), "w", encoding="utf-8").write(pr)
    if a.write and diff:
        open(a.readme, "w", encoding="utf-8").write(proposed)
    print(json.dumps({"ADD": len(adds), "UPDATED": len(changes), "REVIEW": len(review), "VARIANTS": len(variants),
                      **{k: len(v) for k, v in buckets.items()}}))
    log(f"Done -> {a.out}/report.md, README.proposed.md, README.diff")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""News briefing collector.

Fetches RSS feeds, Google Trends (AT/GB/US) and the weather for Wien,
Neuberg im Burgenland and Villach, and writes everything to data/briefing.json.
Runs on GitHub Actions (see .github/workflows/collect.yml).
The Claude routine then reads data/briefing.json, curates it and sends the e-mail.
"""
import html
import json
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import feedparser
import requests

VIENNA = ZoneInfo("Europe/Vienna")
UA = "Mozilla/5.0 (compatible; NewsBriefingBot/1.0; +https://github.com/mmarlovics-ats/news-briefing)"
TIMEOUT = 25
OUT = Path(__file__).parent / "data" / "briefing.json"

# Window per section (hours back). Claude applies the exact period rules afterwards.
WINDOWS = {
    "austria": 40, "world": 40, "web": 40, "tech": 40,
    "music": 72, "art": 72, "gaming": 72, "pop": 72, "cycling": 96,
}
PER_SOURCE_CAP = 8
# Michael has Guardian and NYT subscriptions: let more of their items through.
SOURCE_CAPS = {"The Guardian": 14, "The New York Times": 14}
PER_SECTION_CAP = 70

# (source name, url)
FEEDS = {
    "austria": [
        ("ORF", "https://rss.orf.at/news.xml"),
        ("ORF Wien", "https://rss.orf.at/wien.xml"),
        ("Der Standard", "https://www.derstandard.at/rss/inland"),
        ("Der Standard", "https://www.derstandard.at/rss/wirtschaft"),
        ("Die Presse", "https://www.diepresse.com/rss"),
        ("Salzburger Nachrichten", "https://www.sn.at/xml/rss"),
        ("Kurier", "https://kurier.at/xml/rss"),
        ("profil", "https://www.profil.at/xml/rss"),
        ("APA-OTS Parlamentskorrespondenz", "https://www.ots.at/rss/index"),
        ("Falter", "https://www.falter.at/rss"),
        ("The Guardian", "https://www.theguardian.com/world/austria/rss"),
    ],
    "world": [
        ("The Guardian", "https://www.theguardian.com/world/europe-news/rss"),
        ("The Guardian", "https://www.theguardian.com/world/rss"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/World.xml"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Europe.xml"),
        ("BBC News", "https://feeds.bbci.co.uk/news/world/rss.xml"),
        ("The Economist", "https://www.economist.com/latest/rss.xml"),
        ("The Economist", "https://www.economist.com/international/rss.xml"),
        ("Al Jazeera", "https://www.aljazeera.com/xml/rss/all.xml"),
        ("Le Monde", "https://www.lemonde.fr/en/rss/une.xml"),
        ("DW", "https://rss.dw.com/rdf/rss-en-all"),
        ("NZZ", "https://www.nzz.ch/international.rss"),
        ("Der Spiegel", "https://www.spiegel.de/ausland/index.rss"),
        ("Die Zeit", "https://newsfeed.zeit.de/politik/index"),
        ("Süddeutsche Zeitung", "https://rss.sueddeutsche.de/rss/Politik"),
        ("FAZ", "https://www.faz.net/rss/aktuell/politik/ausland/"),
        ("Tagesschau", "https://www.tagesschau.de/index~rss2.xml"),
        ("Der Standard", "https://www.derstandard.at/rss/international"),
        ("Euronews", "https://www.euronews.com/rss?format=mrss"),
        ("Sky News", "https://feeds.skynews.com/feeds/rss/world.xml"),
        ("France 24", "https://www.france24.com/en/rss"),
        ("NPR", "https://feeds.npr.org/1004/rss.xml"),
        ("ABC Australia", "https://www.abc.net.au/news/feed/2942460/rss.xml"),
        ("Channel NewsAsia", "https://www.channelnewsasia.com/api/v1/rss-outbound-feed?_format=xml&category=6511"),
        ("The Independent", "https://www.independent.co.uk/news/world/rss"),
        ("The Guardian (Reuters-Themen)", "https://www.theguardian.com/business/rss"),
        ("The Guardian", "https://www.theguardian.com/us-news/rss"),
        ("The Guardian", "https://www.theguardian.com/environment/rss"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/HomePage.xml"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/MiddleEast.xml"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Business.xml"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Climate.xml"),
    ],
    "web": [
        ("heise", "https://www.heise.de/rss/heise-top-atom.xml"),
        ("netzpolitik.org", "https://netzpolitik.org/feed/"),
        ("Golem", "https://rss.golem.de/rss.php?feed=RSS2.0"),
        ("t3n", "https://t3n.de/rss.xml"),
        ("ComputerBase", "https://www.computerbase.de/rss/news.xml"),
        ("Der Standard", "https://www.derstandard.at/rss/web"),
        ("The Verge", "https://www.theverge.com/rss/index.xml"),
        ("Ars Technica", "https://feeds.arstechnica.com/arstechnica/index"),
        ("Wired", "https://www.wired.com/feed/rss"),
        ("404 Media", "https://www.404media.co/rss/"),
        ("TechCrunch", "https://techcrunch.com/feed/"),
        ("Engadget", "https://www.engadget.com/rss.xml"),
        ("The Guardian", "https://www.theguardian.com/uk/technology/rss"),
        ("The Register", "https://www.theregister.com/headlines.atom"),
        ("The Guardian", "https://www.theguardian.com/media/rss"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Technology.xml"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/PersonalTech.xml"),
    ],
    "tech": [
        ("heise", "https://www.heise.de/rss/heise-top-atom.xml"),
        ("Golem", "https://rss.golem.de/rss.php?feed=RSS2.0"),
        ("t3n", "https://t3n.de/rss.xml"),
        ("ComputerBase", "https://www.computerbase.de/rss/news.xml"),
        ("The Verge", "https://www.theverge.com/rss/index.xml"),
        ("Ars Technica", "https://feeds.arstechnica.com/arstechnica/index"),
        ("Wired", "https://www.wired.com/feed/rss"),
        ("MIT Technology Review", "https://www.technologyreview.com/feed/"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Technology.xml"),
        ("Rest of World", "https://restofworld.org/feed/latest"),
        ("TechCrunch", "https://techcrunch.com/feed/"),
        ("Engadget", "https://www.engadget.com/rss.xml"),
        ("The Guardian", "https://www.theguardian.com/technology/rss"),
        ("The Guardian", "https://www.theguardian.com/science/rss"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Science.xml"),
    ],
    "music": [
        ("Pitchfork", "https://pitchfork.com/rss/news/"),
        ("The Quietus", "https://thequietus.com/feed/"),
        ("The Guardian", "https://www.theguardian.com/music/rss"),
        ("Music Business Worldwide", "https://www.musicbusinessworldwide.com/feed/"),
        ("NME", "https://www.nme.com/news/music/feed"),
        ("Stereogum", "https://www.stereogum.com/feed/"),
        ("Billboard", "https://www.billboard.com/feed/"),
        ("Rolling Stone", "https://www.rollingstone.com/music/music-news/feed/"),
        ("Consequence", "https://consequence.net/feed/"),
        ("DIY", "https://diymag.com/feed"),
        ("Mixmag", "https://mixmag.net/rss.xml"),
        ("Der Standard", "https://www.derstandard.at/rss/kultur"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Music.xml"),
    ],
    "art": [
        ("The Art Newspaper", "https://www.theartnewspaper.com/rss.xml"),
        ("Artnet", "https://news.artnet.com/feed"),
        ("ARTnews", "https://www.artnews.com/feed/"),
        ("Monopol", "https://www.monopol-magazin.de/rss.xml"),
        ("The Guardian", "https://www.theguardian.com/artanddesign/rss"),
        ("The Guardian", "https://www.theguardian.com/books/rss"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Arts.xml"),
        ("Der Standard", "https://www.derstandard.at/rss/kultur"),
        ("Dezeen", "https://www.dezeen.com/feed/"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/ArtandDesign.xml"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Books.xml"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Theater.xml"),
        ("The Guardian", "https://www.theguardian.com/stage/rss"),
    ],
    "gaming": [
        ("Eurogamer", "https://www.eurogamer.net/feed"),
        ("GamesIndustry.biz", "https://www.gamesindustry.biz/feed"),
        ("Rock Paper Shotgun", "https://www.rockpapershotgun.com/feed"),
        ("The Verge", "https://www.theverge.com/rss/games/index.xml"),
        ("Polygon", "https://www.polygon.com/rss/index.xml"),
        ("PC Gamer", "https://www.pcgamer.com/rss/"),
        ("Game Developer", "https://www.gamedeveloper.com/rss.xml"),
        ("Ars Technica", "https://feeds.arstechnica.com/arstechnica/gaming"),
        ("Video Games Chronicle", "https://www.videogameschronicle.com/feed/"),
        ("Nintendo Life", "https://www.nintendolife.com/feeds/latest"),
        ("IGN", "https://www.ign.com/rss/v2/articles/feed"),
        ("The Guardian", "https://www.theguardian.com/games/rss"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Games.xml"),
    ],
    "pop": [
        ("Variety", "https://variety.com/feed/"),
        ("The Hollywood Reporter", "https://www.hollywoodreporter.com/feed/"),
        ("Deadline", "https://deadline.com/feed/"),
        ("IndieWire", "https://www.indiewire.com/feed/"),
        ("The Guardian", "https://www.theguardian.com/film/rss"),
        ("The Guardian", "https://www.theguardian.com/tv-and-radio/rss"),
        ("The Guardian", "https://www.theguardian.com/culture/rss"),
        ("SlashFilm", "https://www.slashfilm.com/feed/"),
        ("The A.V. Club", "https://www.avclub.com/rss"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Movies.xml"),
        ("The New York Times", "https://rss.nytimes.com/services/xml/rss/nyt/Television.xml"),
        ("Der Standard", "https://www.derstandard.at/rss/kultur"),
    ],
    "cycling": [
        ("Escape Collective", "https://escapecollective.com/feed/"),
        ("The Radavist", "https://theradavist.com/feed/"),
        ("Bikepacking.com", "https://bikepacking.com/feed/"),
        ("VeloNews", "https://velo.outsideonline.com/feed/"),
        ("road.cc", "https://road.cc/rss"),
        ("Cycling Weekly", "https://www.cyclingweekly.com/feeds/all"),
        ("The Guardian", "https://www.theguardian.com/sport/cycling/rss"),
    ],
}

PLACES = {
    "Wien": (48.21, 16.37),
    "Neuberg im Burgenland": (47.167, 16.267),
    "Villach": (46.61, 13.85),
}

# Titles/links that are never news (ads, deals, listicles, how-to-watch, single reviews)
JUNK = re.compile(
    r"^(anzeige|sponsored|werbung)\b|\[anzeige\]|black friday|deal[s]?\b|angebot|gutschein|coupon|"
    r"\bbest .* (of|to buy)\b|\bwin!|giveaway|horoskop|"
    r"\b(how|where) to (watch|stream|buy)\b|\bwhat to watch\b|\bfor free online\b|livestream .* free|"
    r"\bdrops? to( just)? \$|\blowest price\b|\bsave \$\d|\$\d+(\.\d\d)? (off|at)\b|\d+% off\b",
    re.I,
)
# A single review (album, game, film, episode): Claude skips these anyway. Not for cycling (gear reviews are fine).
REVIEW = re.compile(r"(\breview\s*$|\breview\s*[–—:-]|^review:|\brecap\b|episode \d+ .*review)", re.I)
AD_LINK = re.compile(r"/(anzeige|sponsored|advertorial|partner)(/|-)|[?&](utm_campaign=sponsored)", re.I)
AD_TEXT = re.compile(r"\b(anzeige|sponsored content|bezahlte partnerschaft|werbung)\b", re.I)
BANNED_HOSTS = ("collider.com",)
# Tracking parameters that feeds append to links (BBC ?at_medium=RSS&at_campaign=rss, Der Standard ?ref=rss, ...)
TRACKING = re.compile(
    r"^(utm_[a-z]+|at_[a-z]+|ref|traffic_source|wt_mc|wt\.mc_id|cmpid|smid|partner|emc|ito|rss|mc_cid|mc_eid|fbclid|gclid|ns_[a-z]+|ocid|src)$",
    re.I,
)
BOILERPLATE = re.compile(r"\s*(The post .{0,200}? appeared first on .*$|Read more\s*$|Lesen Sie den kompletten Artikel auf .*$|weiterlesen auf \S+\s*$|Read the full article at .*$)", re.I)


def clean_url(url):
    """Drop tracking parameters and fragments so links are short and stable."""
    from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode
    try:
        parts = urlsplit(url.strip())
        query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if not TRACKING.match(k)]
        return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), ""))
    except Exception:  # noqa: BLE001
        return url.strip()


def is_junk(section, item, now):
    """Pre-filter so Claude gets clean candidate lists."""
    title, link, summary = item["title"], item["link"], item["summary"]
    host = link.split("/")[2].lower() if link.count("/") >= 2 else ""
    if any(host.endswith(b) for b in BANNED_HOSTS):
        return True
    if JUNK.search(title) or AD_LINK.search(link) or AD_TEXT.search(title):
        return True
    if section != "cycling" and REVIEW.search(title):
        return True
    # APA-OTS: keep only genuine Parlamentskorrespondenz (PK) releases
    if "ots.at" in host and not ("_PK" in link or "parlamentskorrespondenz" in (title + " " + summary).lower()):
        return True
    if item["published"] and datetime.fromisoformat(item["published"]) > now + timedelta(hours=1):
        return True  # wrong (future) date in the feed
    if not summary or norm_title(summary) == norm_title(title):
        return True  # no usable context for the lead line
    return False


def session():
    s = requests.Session()
    s.headers.update({"User-Agent": UA, "Accept": "application/rss+xml, application/xml, text/xml, */*"})
    return s


def clean(text, limit=300):
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", text)
    text = html.unescape(text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit]


def entry_time(e):
    for key in ("published_parsed", "updated_parsed"):
        t = e.get(key)
        if t:
            return datetime(*t[:6], tzinfo=timezone.utc)
    return None


def norm_title(t):
    return re.sub(r"[^a-z0-9äöüß]+", "", t.lower())[:80]


def fetch_feed(args):
    section, name, url = args
    status = {"section": section, "source": name, "url": url, "ok": False, "items": 0, "error": ""}
    try:
        r = session().get(url, timeout=TIMEOUT)
        if r.status_code != 200:
            status["error"] = f"HTTP {r.status_code}"
            return status, []
        d = feedparser.parse(r.content)
        items = []
        for e in d.entries:
            link = clean_url(e.get("link") or "")
            title = clean(e.get("title"), 300)
            if not link or not title:
                continue
            summary = BOILERPLATE.sub("", clean(e.get("summary") or e.get("description") or "", 400)).strip()[:300]
            t = entry_time(e)
            items.append({
                "title": title,
                "link": link,
                "source": name,
                "published": t.isoformat() if t else None,
                "summary": summary,
            })
        status["ok"] = True
        status["items"] = len(items)
        return status, items
    except Exception as ex:  # noqa: BLE001
        status["error"] = str(ex)[:120]
        return status, []


def collect_news(now):
    jobs = [(sec, n, u) for sec, feeds in FEEDS.items() for n, u in feeds]
    with ThreadPoolExecutor(max_workers=12) as ex:
        results = list(ex.map(fetch_feed, jobs))
    statuses, per_section = [], {s: [] for s in FEEDS}
    for (sec, _n, _u), (status, items) in zip(jobs, results):
        statuses.append(status)
        per_section[sec].extend(items)

    out = {}
    for sec, items in per_section.items():
        cutoff = now - timedelta(hours=WINDOWS[sec])
        seen_t, seen_l, kept, per_src = set(), set(), [], {}
        items.sort(key=lambda i: i["published"] or "", reverse=True)
        for i in items:
            if i["published"] is None or datetime.fromisoformat(i["published"]) < cutoff:
                continue
            if is_junk(sec, i, now):
                continue
            nt = norm_title(i["title"])
            if nt in seen_t or i["link"] in seen_l:
                continue
            if per_src.get(i["source"], 0) >= SOURCE_CAPS.get(i["source"], PER_SOURCE_CAP):
                continue
            seen_t.add(nt)
            seen_l.add(i["link"])
            per_src[i["source"]] = per_src.get(i["source"], 0) + 1
            kept.append(i)
            if len(kept) >= PER_SECTION_CAP:
                break
        out[sec] = kept
    return out, statuses


def parse_trends(content):
    """Parse the Google Trends RSS with ElementTree (feedparser keeps only one news item)."""
    from email.utils import parsedate_to_datetime
    import xml.etree.ElementTree as ET

    def local(tag):
        return tag.rsplit("}", 1)[-1]

    root = ET.fromstring(content)
    items = []
    for item in root.iter("item"):
        row = {"term": "", "traffic": "", "published": None, "news": []}
        for child in item:
            name = local(child.tag)
            if name == "title":
                row["term"] = (child.text or "").strip()
            elif name == "approx_traffic":
                row["traffic"] = (child.text or "").strip()
            elif name == "pubDate" and child.text:
                try:
                    row["published"] = parsedate_to_datetime(child.text).astimezone(timezone.utc).isoformat()
                except Exception:  # noqa: BLE001
                    pass
            elif name == "news_item":
                n = {local(c.tag): (c.text or "").strip() for c in child}
                if n.get("news_item_url"):
                    row["news"].append({
                        "title": clean(n.get("news_item_title"), 200),
                        "source": clean(n.get("news_item_source"), 80),
                        "url": n["news_item_url"],
                    })
        if row["term"]:
            items.append(row)
        if len(items) >= 10:
            break
    return items


def fetch_trends(geo, now):
    """Google Trends RSS. Plain URL is often a stale cache -> cache-buster + freshness check."""
    stamp = now.astimezone(VIENNA).strftime("%Y%m%d%H%M")
    for attempt, suffix in enumerate(["", "a", "b", "c"]):
        url = f"https://trends.google.com/trending/rss?geo={geo}&hours=24&cb={stamp}{suffix}"
        try:
            r = session().get(url, timeout=TIMEOUT)
            if r.status_code != 200:
                continue
            items = parse_trends(r.content)
            if not items:
                continue
            newest = max((datetime.fromisoformat(i["published"]) for i in items if i["published"]), default=None)
            if newest and now - newest < timedelta(hours=36):
                return {"fresh": True, "attempt": attempt + 1, "items": items}
        except Exception:  # noqa: BLE001
            continue
    return {"fresh": False, "attempt": 4, "items": []}


def fetch_weather(target_date):
    out = {}
    for place, (lat, lon) in PLACES.items():
        url = f"https://api.brightsky.dev/weather?lat={lat}&lon={lon}&date={target_date}&tz=Europe/Vienna"
        data = None
        for _ in range(2):
            try:
                r = session().get(url, timeout=TIMEOUT)
                if r.status_code == 200:
                    data = r.json()
                    break
            except Exception:  # noqa: BLE001
                continue
        if not data:
            out[place] = None
            continue
        rows = data.get("weather", [])
        day = [w for w in rows if w["timestamp"][:10] == target_date]

        def at(h):
            for w in day:
                if w["timestamp"][11:13] == f"{h:02d}":
                    return {
                        "temp_c": w.get("temperature"),
                        "precip_mm": w.get("precipitation"),
                        "precip_prob_pct": w.get("precipitation_probability"),
                        "wind_kmh": w.get("wind_speed"),
                        "condition": w.get("condition"),
                        "icon": w.get("icon"),
                    }
            return None

        temps = [w["temperature"] for w in day if w.get("temperature") is not None]
        out[place] = {
            "07:00": at(7), "12:00": at(12), "18:00": at(18),
            "min_c": min(temps) if temps else None,
            "max_c": max(temps) if temps else None,
            "source": "Bright Sky (DWD)",
        }
    return out


KOTTKE_FEED = "https://feeds.kottke.org/main"


def kottke_month_posts(sess, year, month):
    """Posts listed on a kottke.org monthly archive page (https://kottke.org/YY/MM/)."""
    yy, mm = f"{year % 100:02d}", f"{month:02d}"
    url = f"https://kottke.org/{yy}/{mm}/"
    r = sess.get(url, timeout=TIMEOUT, headers={"Accept": "text/html,*/*"})
    if r.status_code != 200:
        return url, [], f"HTTP {r.status_code}"
    page = r.text
    pat = re.compile(
        r'<a[^>]+href="((?:https?://(?:www\.)?kottke\.org)?/' + yy + "/" + mm
        + r'/[^"#?]+)"[^>]*>(.*?)</a>', re.S | re.I)
    date_re = re.compile(r"^(?:[A-Z][a-z]{2} \d{1,2}, \d{4}|older posts|newer posts|permalink|link|more)$", re.I)
    matches = list(pat.finditer(page))
    by_link = {}
    for i, m in enumerate(matches):
        link = m.group(1)
        if link.startswith("/"):
            link = "https://kottke.org" + link
        link = link.replace("http://", "https://").replace("://www.", "://")
        if re.search(r"^\d+/?$", link.split(f"/{yy}/{mm}/", 1)[1] if f"/{yy}/{mm}/" in link else ""):
            continue  # pagination ("Older posts")
        nxt = matches[i + 1].start() if i + 1 < len(matches) else len(page)
        text = clean(m.group(2), 200)
        context = clean(page[m.end():min(nxt, m.end() + 3000)], 400)
        context = re.sub(r"^(?:by Jason Kottke\s*·?\s*)?(?:gift link\s*)?", "", context)
        context = re.split(r"\s(?:Fave\s*·|Tags?:|Share\s*·|×\s)", context)[0].strip()
        post = by_link.setdefault(link, {"title": "", "link": link, "summary": "",
                                         "month": datetime(year, month, 1).strftime("%B %Y")})
        if text and not date_re.match(text) and len(text) >= 8 and len(text) > len(post["title"]):
            post["title"] = text
        if len(context) > len(post["summary"]):
            post["summary"] = context[:300]
    posts = []
    for post in by_link.values():
        if not post["title"]:
            first = re.split(r"(?<=[.!?…])\s", post["summary"], maxsplit=1)[0]
            post["title"] = first[:120].rstrip(" .")
        if len(post["title"]) >= 8:
            posts.append(post)
    return url, posts, ""


def fetch_kottke(now):
    """kottke.org: 10 newest feed entries plus 10 random archive posts.

    Fetched here because the Claude routine's shell cannot reach kottke.org."""
    import random
    sess = session()
    out = {"latest": [], "archive": [], "status": {}}
    try:
        r = sess.get(KOTTKE_FEED, timeout=TIMEOUT)
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code}")
        d = feedparser.parse(r.content)
        items = []
        for e in d.entries:
            pub = e.get("published_parsed")
            link = clean_url(e.get("link") or "")
            title = clean(e.get("title"), 300)
            if not pub or not link or not title:
                continue
            t = datetime(*pub[:6], tzinfo=timezone.utc)
            if t < now - timedelta(days=21) or t > now + timedelta(hours=1):
                continue  # skips old posts that were only re-published
            items.append({"title": title, "link": link, "published": t.isoformat(),
                          "summary": clean(e.get("summary") or e.get("content", [{}])[0].get("value", ""), 300)})
        items.sort(key=lambda x: x["published"], reverse=True)
        out["latest"] = items[:10]
        out["status"]["feed"] = f"ok, {len(items)} recent entries"
    except Exception as ex:  # noqa: BLE001
        out["status"]["feed"] = str(ex)[:120]

    rng = random.Random()
    last = (now.astimezone(VIENNA).replace(day=1) - timedelta(days=1))
    months, tried, logs = set(), 0, []
    while len(out["archive"]) < 10 and tried < 6:
        y = rng.randint(1998, last.year)
        mth = rng.randint(1, 12 if y < last.year else last.month)
        if (y, mth) in months:
            continue
        months.add((y, mth))
        tried += 1
        try:
            url, posts, err = kottke_month_posts(sess, y, mth)
        except Exception as ex:  # noqa: BLE001
            logs.append(f"{y}-{mth:02d}: {str(ex)[:80]}")
            continue
        logs.append(f"{url}: {err or str(len(posts)) + ' posts'}")
        good = [p for p in posts if len(p["summary"]) >= 40] or posts
        rng.shuffle(good)
        out["archive"].extend(good[:4][: 10 - len(out["archive"])])
    out["status"]["archive"] = logs
    return out


WIKI_API = "https://en.wikipedia.org/w/api.php"
WIKI_SUMMARY = "https://en.wikipedia.org/api/rest_v1/page/summary/"
WIKI_SOURCES = [
    "Wikipedia:Unusual articles",
    "Wikipedia:Unusual articles/Mathematics and numbers",
    "Wikipedia:Unusual articles/Language",
    "List of paradoxes",
    "List of eponymous laws",
    "List of cognitive biases",
]


def wiki_candidates(sess, page, log):
    """Article titles linked from a Wikipedia page (main namespace only)."""
    r = sess.get(WIKI_API, params={"action": "parse", "page": page, "prop": "links",
                                   "format": "json", "formatversion": "2"}, timeout=TIMEOUT)
    if r.status_code != 200:
        log.append(f"{page}: HTTP {r.status_code}")
        return []
    links = r.json().get("parse", {}).get("links", [])
    titles = [l["title"] for l in links if l.get("ns") == 0 and l.get("exists", True)]
    log.append(f"{page}: {len(titles)} links")
    return titles


def wiki_summary(sess, title):
    r = sess.get(WIKI_SUMMARY + requests.utils.quote(title.replace(" ", "_"), safe=""), timeout=TIMEOUT)
    if r.status_code != 200:
        return None
    j = r.json()
    extract = clean(j.get("extract"), 400)
    link = (j.get("content_urls") or {}).get("desktop", {}).get("page")
    if j.get("type") != "standard" or len(extract) < 80 or not link:
        return None
    if re.search(r"massacre|murder|shooting|suicide|rape|sexual abuse|terroris|genocide|holocaust|\\bkilled\\b",
                 j.get("title", "") + " " + extract, re.I):
        return None  # keep the rabbit holes light
    return {"title": j.get("title") or title, "link": link,
            "description": clean(j.get("description"), 120), "summary": extract}


def safe_call(fn, *a):
    try:
        return fn(*a)
    except Exception:  # noqa: BLE001
        return None


def fetch_wikipedia(now):
    """Quirky Wikipedia articles ("rabbit holes"): ~15 candidates with title, exact URL and
    lead-paragraph summary, picked at random from curated 'unusual' pages.

    Fetched here because the Claude routine cannot fetch Wikipedia unattended."""
    import random
    sess = session()
    rng = random.Random()
    out = {"items": [], "status": []}
    pool = []
    sources = WIKI_SOURCES[:]
    rng.shuffle(sources)
    for page in sources[:4]:
        try:
            titles = wiki_candidates(sess, page, out["status"])
        except Exception as ex:  # noqa: BLE001
            out["status"].append(f"{page}: {str(ex)[:80]}")
            continue
        rng.shuffle(titles)
        pool.extend((page, t) for t in titles[:12])
    seen, picks = set(), []
    for page, t in pool:
        if t not in seen:
            seen.add(t)
            picks.append((page, t))
    rng.shuffle(picks)
    with ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(lambda pt: (pt[0], safe_call(wiki_summary, sess, pt[1])), picks[:40]))
    for page, item in results:
        if item and len(out["items"]) < 15:
            item["list"] = page
            out["items"].append(item)
    out["status"].append(f"{len(out['items'])} usable articles")
    return out


def main():
    now = datetime.now(timezone.utc)
    vienna = now.astimezone(VIENNA)
    # GitHub starts scheduled runs late (often 30+ min, sometimes hours), so the
    # workflow fires several times per window. A scheduled run proceeds when it
    # is inside the morning (04-10) or evening (17-22) window in Vienna AND the
    # existing data is older than 5 hours - i.e. the first run per window wins.
    if not os.environ.get("FORCE"):
        if not (4 <= vienna.hour <= 10 or 17 <= vienna.hour <= 22):
            print(f"Vienna time {vienna:%H:%M} - outside the collection windows, exiting.")
            return 0
        try:
            last = datetime.fromisoformat(json.loads(OUT.read_text(encoding="utf-8"))["generated_at"])
            if now - last < timedelta(hours=5):
                print(f"Data from {last:%Y-%m-%d %H:%M} UTC is fresh enough, exiting.")
                return 0
        except Exception:
            pass  # no or unreadable data: collect

    run = "morning" if vienna.hour < 12 else "evening"
    target = vienna.date() if run == "morning" else (vienna + timedelta(days=1)).date()

    news, statuses = collect_news(now)
    trends = {geo: fetch_trends(geo, now) for geo in ("AT", "GB", "US")}
    weather = fetch_weather(target.isoformat())
    kottke = fetch_kottke(now)
    wikipedia = fetch_wikipedia(now)

    ok = sum(1 for s in statuses if s["ok"])
    payload = {
        "generated_at": now.isoformat(),
        "generated_vienna": vienna.strftime("%Y-%m-%d %H:%M"),
        "run": run,
        "weather_date": target.isoformat(),
        "weather": weather,
        "trends": trends,
        "news": news,
        "kottke": kottke,
        "wikipedia": wikipedia,
        "feed_status": {"ok": ok, "total": len(statuses), "failed": [s for s in statuses if not s["ok"]]},
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    counts = {k: len(v) for k, v in news.items()}
    print(f"feeds ok {ok}/{len(statuses)}; items per section {counts}")
    print("trends fresh:", {g: t["fresh"] for g, t in trends.items()})
    print("weather ok:", {p: bool(w) for p, w in weather.items()})
    print("kottke:", len(kottke["latest"]), "latest,", len(kottke["archive"]), "archive,", kottke["status"])
    print("wikipedia:", len(wikipedia["items"]), "articles,", wikipedia["status"])
    return 0


if __name__ == "__main__":
    sys.exit(main())

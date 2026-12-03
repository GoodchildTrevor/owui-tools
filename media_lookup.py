"""
title: Universal Media Lookup Tool
author: Ruslan
description: >
    Unified interface to search, fetch details, images, videos, credits,
    similar-items and genre-based discovery across Steam, TMDB, Hardcover,
    ComicVine, IGDB and MusicBrainz. All credentials are supplied per-user
    via UserValves.

    Design principles:
    - search_media / get_trending / discover_media return SHORT trimmed
      items (many results at once -> keep each item small).
    - get_media_details returns the FULL text description for the item
      (no truncation) plus core metadata, AND a "poster_display_markdown"
      field with a single ready-to-paste poster image - the model should
      paste this alongside the details text so every detail lookup shows
      exactly one cover image automatically, without a separate tool call.
    - get_media_images is ONLY for additional screenshots/gallery art (NOT
      the poster/cover, which already comes from get_media_details). It
      returns "display_markdown" as a plain GFM markdown TABLE (small
      thumbnail-sized images side-by-side in table cells, capped at 4 by
      default) instead of one full-width image per line, so screenshots
      stay visually grouped and don't cause horizontal overflow/scrolling.
    - Rendering constraint discovered from testing: this chat UI's
      sanitizer allowlists specific safe embeds (like a YouTube <iframe>)
      but does NOT render generic raw HTML combos (<div>, <a><img
      style=...>) - those show as literal escaped text. So:
        * trailers (tmdb/igdb) use a real <iframe> embed (allowlisted,
          confirmed working) - NOT recreated as a styled HTML link.
        * screenshots use a plain GFM Markdown table (pure ![]() syntax,
          no HTML at all) since a styled flex/grid div does not render.
    - Both fields ("poster_display_markdown" in get_media_details and
      "display_markdown" in get_media_images/get_media_videos) MUST be
      pasted verbatim into the model's reply, using pure Markdown/allowed
      HTML only - never wrap them in a code block, never re-format them.
    - For games, Steam and IGDB are complementary, not duplicated:
        * IGDB is the PRIMARY source for description, trailers, box art,
          screenshots, similar games and genre-based discovery.
        * Steam is the PRIMARY source for store-specific data: price, DLCs,
          platforms, owned-library/achievements, and its own store
          screenshots/header banner (different assets than IGDB's box art).
        * Steam trailers exist ONLY as a FALLBACK for games not listed on
          IGDB - call IGDB first, retry with Steam only on "game not found".
          Steam serves DASH/HLS, not YouTube ids, so Steam trailers are
          always a clickable thumbnail link, never an iframe.
    - For music, MusicBrainz and ListenBrainz are complementary, both keyed
      by MBIDs:
        * MusicBrainz is the PRIMARY source for canonical metadata (release
          dates, track lists, artist relationships, MBIDs) but has NO cover
          art of its own (covers come from the Cover Art Archive) and NO
          trending/popularity data.
        * ListenBrainz gives the popularity signals: similar artists, an
          artist's most listened tracks, sitewide weekly charts. It needs
          MBIDs, so search_music (MusicBrainz) comes first.
        * Neither has artist photos.
        * Last.fm was removed in 6.0.0: since 2026-12-01 every Last.fm API
          method answers error 33 "Pro Required" (paid plan only).
        * MusicBrainz enforces a hard 1 request/second rate limit per IP
          with no way to raise it via API key - a module-level throttle
          lock is used to serialize and pace ALL MusicBrainz calls
          (including across different user sessions in the same process).
    - Errors are split into network (RequestException), HTTP status
      (HTTPError, carries error_code) and logical (ValueError, e.g. "not
      found", "missing credentials") so the model can decide whether to
      retry, switch source, or give up.
version: 6.0.0
"""

import inspect
import json
import re
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable, Optional, Literal

import requests
from pydantic import BaseModel, Field

# Twitch app tokens are bound to the client_id that requested them, so the cache is keyed by client_id:
# different users with their own IGDB credentials must not share one token.
_igdb_token_cache: dict = {}
_igdb_game_cache: dict = {}
_IGDB_CACHE_TTL = 300
_HTML_TAG_RE = re.compile(r"<[^>]+>")
# URL parameters that carry credentials (Steam "key", ComicVine/TMDB v3 "api_key", "client_secret", tokens).
_SECRET_PARAM_RE = re.compile(
    r"(?i)\b((?:api_)?key|client_secret|(?:access_)?token|steamid)=[^&\s'\")]+"
)
# MusicBrainz identifiers (MBIDs) are UUIDs; ListenBrainz endpoints accept nothing else.
_MBID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")

_musicbrainz_lock = threading.Lock()
_musicbrainz_last_call = {"ts": 0.0}
_MUSICBRAINZ_MIN_INTERVAL = (
    1.05  # seconds; MB hard-limits at 1 req/sec, small buffer added
)


def _session_with_retry() -> requests.Session:
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry

    s = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.mount("http://", HTTPAdapter(max_retries=retry))
    return s


def _throttle_musicbrainz():
    """
    Process-wide serialization + pacing for MusicBrainz calls. MusicBrainz enforces a
    hard 1 request/second limit per IP with no way to raise it via API key/auth - going
    over it returns HTTP 503 for ALL subsequent requests, not a graceful slowdown. This
    lock+sleep pattern ensures every call across all adapters/threads in this process is
    spaced at least _MUSICBRAINZ_MIN_INTERVAL apart, regardless of which user triggered it.
    """
    with _musicbrainz_lock:
        elapsed = time.time() - _musicbrainz_last_call["ts"]
        if elapsed < _MUSICBRAINZ_MIN_INTERVAL:
            time.sleep(_MUSICBRAINZ_MIN_INTERVAL - elapsed)
        _musicbrainz_last_call["ts"] = time.time()


def _clean_html(text: Optional[str]) -> Optional[str]:
    """Strip HTML tags but keep the full text content (no length cut)."""
    if not text:
        return text
    text = re.sub(r"<br\s*/?>", "\n", text)
    text = re.sub(r"</li\s*>", "\n", text)
    text = _HTML_TAG_RE.sub("", text)
    text = re.sub(r"\n{3,}", "\n\n", text).strip()
    return text


def _short(text: Optional[str], n: int = 200) -> Optional[str]:
    """Used ONLY for list-style results (search/trending/discover), not for details."""
    if not text:
        return text
    text = str(text)
    return text if len(text) <= n else text[: n - 1].rsplit(" ", 1)[0] + "…"


def _unix_to_date(ts) -> Optional[str]:
    """Convert an IGDB Unix timestamp (seconds, UTC) to an ISO date string.

    Models often misread raw Unix timestamps, so dates are returned as YYYY-MM-DD.

    :param ts: Unix timestamp in seconds, or None.
    :return: ISO date string, or None when ``ts`` is empty or not a number.
    """
    if ts is None:
        return None
    try:
        return datetime.fromtimestamp(int(ts), tz=timezone.utc).date().isoformat()
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def _igdb_id(value) -> int:
    """Return an IGDB numeric id, or raise ValueError for anything else.

    The id is put into an Apicalypse query body, so it must be a plain integer.

    :param value: The id as passed by the model (string or int).
    :return: The id as an int.
    :raises ValueError: If ``value`` is not an integer.
    """
    try:
        return int(str(value).strip())
    except ValueError as err:
        raise ValueError(f"igdb item_id must be a numeric id, got {value!r}") from err


def _ok(source: str, data) -> str:
    return json.dumps({"source": source, "data": data}, ensure_ascii=False, default=str)


def _fail(source: str, message: str, error_code: Optional[int] = None) -> str:
    payload = {"source": source, "error": message}
    if error_code is not None:
        payload["error_code"] = error_code
    return json.dumps(payload, ensure_ascii=False)


def _redact(text: str) -> str:
    """Mask credential values in an error text.

    requests puts the full request URL into HTTPError and connection-error messages, and
    Steam, ComicVine and TMDB v3 pass their keys as URL parameters, so a raw error would
    show the key in the chat.

    :param text: The error text.
    :return: The text with every key/secret/token parameter value replaced by "***".
    """
    return _SECRET_PARAM_RE.sub(r"\1=***", text)


def _call_adapter(source: str, fn: Callable):
    """Run a sync adapter call and normalize exceptions into a consistent _fail() payload.

    Error texts go through _redact, so API keys never reach the model or the chat.
    """
    try:
        return fn()
    except requests.HTTPError as e:
        code = e.response.status_code if e.response is not None else None
        return _fail(source, _redact(str(e)), error_code=code)
    except requests.RequestException as e:
        return _fail(source, _redact(f"network error: {e}"))
    except ValueError as e:
        return _fail(source, _redact(str(e)))
    except Exception as e:
        # Boundary of a tool call: any adapter bug becomes an error payload, not a crash.
        return _fail(source, _redact(f"unexpected error: {e}"))


def _inject_poster_markdown(json_str: str) -> str:
    """
    Post-process a successful _ok() JSON string: if data contains a poster_url or
    cover_url field, add a ready-to-paste single-image markdown snippet under
    "poster_display_markdown" using PURE markdown image syntax.
    """
    try:
        obj = json.loads(json_str)
    except (ValueError, TypeError):
        return json_str
    data = obj.get("data")
    if not isinstance(data, dict):
        return json_str
    url = data.get("poster_url") or data.get("cover_url")
    if url:
        data["poster_display_markdown"] = f"\n![poster]({url})\n"
    return json.dumps(obj, ensure_ascii=False, default=str)


def _youtube_iframe(video_id: str, title: str = "") -> str:
    """YouTube iframe embed - confirmed to render in this chat UI's sanitizer allowlist."""
    safe_title = (title or "").replace('"', "'")
    return (
        f'\n<iframe width="480" height="270" src="https://www.youtube.com/embed/{video_id}" '
        f'title="{safe_title}" frameborder="0" allowfullscreen></iframe>\n'
    )


def _markdown_video_link(name: str, thumbnail: Optional[str], url: str) -> str:
    label = name or "Trailer"
    if thumbnail:
        return f"\n[![{label}]({thumbnail})]({url})\n"
    return f"\n[▶ {label}]({url})\n"


def _markdown_image_grid(urls: list, columns: int = 4) -> str:
    """
    Compact grouping WITHOUT raw HTML: a plain GFM markdown table with small
    thumbnail-sized images placed side-by-side in cells. Callers must pass already
    small/thumbnail-sized URLs (not full resolution) to avoid horizontal overflow -
    this function does not resize images itself, it only lays them out.
    """
    urls = [u for u in urls if u]
    if not urls:
        return ""
    cols = max(1, min(columns, len(urls)))
    header = "| " + " | ".join([" "] * cols) + " |"
    sep = "|" + "|".join(["---"] * cols) + "|"
    rows = [header, sep]
    for i in range(0, len(urls), cols):
        chunk = urls[i : i + cols]
        chunk += [""] * (cols - len(chunk))
        cells = " | ".join(f"![]({u})" if u else " " for u in chunk)
        rows.append(f"| {cells} |")
    return "\n\n" + "\n".join(rows) + "\n\n"


# ==================================================================
#                           ADAPTERS
# ==================================================================


class SteamAdapter:
    name = "steam"
    STORE_BASE = "https://store.steampowered.com/api"
    COMMUNITY_BASE = "https://api.steampowered.com"

    def __init__(self, api_key: Optional[str], steam_id: Optional[str]):
        self.api_key = api_key
        self.steam_id = steam_id
        self.session = _session_with_retry()

    def _appdetails(self, app_id: str) -> dict:
        r = self.session.get(
            f"{self.STORE_BASE}/appdetails",
            params={"appids": app_id, "l": "english"},
            timeout=10,
        )
        r.raise_for_status()
        data = r.json().get(str(app_id), {})
        if not data.get("success"):
            raise ValueError("app not found")
        return data.get("data", {})

    def search(self, query: str, limit: int = 10):
        r = self.session.get(
            "https://store.steampowered.com/api/storesearch/",
            params={"term": query, "l": "english", "cc": "US"},
            timeout=10,
        )
        r.raise_for_status()
        items = r.json().get("items", [])[:limit]
        return [
            {
                "id": i.get("id"),
                "name": i.get("name"),
                "type": i.get("type"),
                "price": i.get("price"),
            }
            for i in items
        ]

    def details(self, app_id: str):
        d = self._appdetails(app_id)
        price = d.get("price_overview") or {}
        return {
            "appid": d.get("steam_appid"),
            "name": d.get("name"),
            "type": d.get("type"),
            "is_free": d.get("is_free"),
            "description": _clean_html(
                d.get("detailed_description") or d.get("about_the_game")
            ),
            "developers": d.get("developers"),
            "publishers": d.get("publishers"),
            "genres": [g.get("description") for g in d.get("genres", [])],
            "categories": [c.get("description") for c in d.get("categories", [])],
            "platforms": d.get("platforms"),
            "release_date": (d.get("release_date") or {}).get("date"),
            "price_final_formatted": price.get("final_formatted"),
            "discount_percent": price.get("discount_percent"),
            "recommendations_total": (d.get("recommendations") or {}).get("total"),
            "achievements_total": (d.get("achievements") or {}).get("total"),
            "dlc_count": len(d.get("dlc", [])),
            "content_warning": (d.get("content_descriptors") or {}).get("notes"),
            "website": d.get("website"),
            "support_url": (d.get("support_info") or {}).get("url"),
            "poster_url": d.get("header_image"),
        }

    def screenshot_urls(self, app_id: str) -> list:
        """Small Steam thumbnails only (path_thumbnail, not path_full) to keep the
        gallery table compact and avoid horizontal overflow. Header banner is the
        poster, already shown via details."""
        d = self._appdetails(app_id)
        return [
            s.get("path_thumbnail")
            for s in d.get("screenshots", [])
            if s.get("path_thumbnail")
        ]

    def trailer_items(self, app_id: str) -> list:
        """
        Fallback-only trailers for games not listed on IGDB. Steam serves DASH/HLS
        streams, not a direct playable file or YouTube id, so these are always a
        clickable thumbnail link, never an embedded player.
        """
        d = self._appdetails(app_id)
        out = []
        for m in d.get("movies", []):
            play_url = m.get("hls_h264") or m.get("dash_h264") or m.get("dash_av1")
            if play_url:
                out.append(
                    {
                        "name": m.get("name"),
                        "thumbnail": m.get("thumbnail"),
                        "url": play_url,
                    }
                )
        return out

    def credits(self, app_id: str):
        d = self._appdetails(app_id)
        return {"developers": d.get("developers"), "publishers": d.get("publishers")}

    def popular(self, limit: int = 10):
        r = self.session.get(
            f"{self.STORE_BASE}/featuredcategories",
            params={"l": "english", "cc": "US"},
            timeout=10,
        )
        r.raise_for_status()
        top = r.json().get("top_sellers", {}).get("items", [])[:limit]
        return [{"id": t.get("id"), "name": t.get("name")} for t in top]

    def library(self, limit: int = 200):
        if not self.api_key or not self.steam_id:
            raise ValueError("steam_api_key and steam_id required in UserValves")
        r = self.session.get(
            f"{self.COMMUNITY_BASE}/IPlayerService/GetOwnedGames/v1/",
            params={
                "key": self.api_key,
                "steamid": self.steam_id,
                "include_appinfo": 1,
                "include_played_free_games": 1,
            },
            timeout=10,
        )
        r.raise_for_status()
        games = r.json().get("response", {}).get("games", [])[:limit]
        return [
            {
                "appid": g.get("appid"),
                "name": g.get("name"),
                "playtime_forever_min": g.get("playtime_forever"),
            }
            for g in games
        ]

    def achievements(self, app_id: str):
        if not self.api_key or not self.steam_id:
            raise ValueError("steam_api_key and steam_id required in UserValves")
        r = self.session.get(
            f"{self.COMMUNITY_BASE}/ISteamUserStats/GetPlayerAchievements/v1/",
            params={
                "key": self.api_key,
                "steamid": self.steam_id,
                "appid": app_id,
                "l": "english",
            },
            timeout=10,
        )
        r.raise_for_status()
        data = r.json().get("playerstats", {})
        if not data.get("success"):
            raise ValueError(
                data.get(
                    "error", "unknown error (game may have no stats or is private)"
                )
            )
        return [
            {"name": a.get("apiname"), "achieved": a.get("achieved")}
            for a in data.get("achievements", [])
        ]

    def recently_played(self):
        if not self.api_key or not self.steam_id:
            raise ValueError("steam_api_key and steam_id required in UserValves")
        r = self.session.get(
            f"{self.COMMUNITY_BASE}/IPlayerService/GetRecentlyPlayedGames/v1/",
            params={"key": self.api_key, "steamid": self.steam_id},
            timeout=10,
        )
        r.raise_for_status()
        return r.json().get("response", {}).get("games", [])


class TMDBAdapter:
    name = "tmdb"
    BASE = "https://api.themoviedb.org/3"
    IMG_BASE = "https://image.tmdb.org/t/p/w780"
    THUMB_BASE = "https://image.tmdb.org/t/p/w300"

    def __init__(self, api_key: Optional[str], bearer_token: Optional[str]):
        self.api_key = api_key
        self.bearer_token = bearer_token
        self.session = _session_with_retry()

    def _headers_params(self, extra=None):
        params = dict(extra or {})
        headers = {}
        if self.bearer_token:
            headers["Authorization"] = f"Bearer {self.bearer_token}"
        elif self.api_key:
            params["api_key"] = self.api_key
        else:
            raise ValueError("tmdb_api_key or tmdb_bearer_token required in UserValves")
        return headers, params

    def _get(self, path, params=None):
        headers, params = self._headers_params(params)
        r = self.session.get(
            f"{self.BASE}{path}", headers=headers, params=params, timeout=10
        )
        r.raise_for_status()
        return r.json()

    def _img(self, path):
        return f"{self.IMG_BASE}{path}" if path else None

    def _thumb(self, path):
        return f"{self.THUMB_BASE}{path}" if path else None

    def search(self, media_type: str, query: str, limit: int = 10):
        kind = "multi" if media_type not in ("movie", "tv", "person") else media_type
        data = self._get(f"/search/{kind}", {"query": query, "language": "en-US"})
        results = data.get("results", [])[:limit]
        return [
            {
                "id": r.get("id"),
                "title": r.get("title") or r.get("name"),
                "media_type": r.get("media_type", kind),
                "release_date": r.get("release_date") or r.get("first_air_date"),
                "vote_average": r.get("vote_average"),
                "overview": _short(r.get("overview")),
                "poster_url": self._img(r.get("poster_path")),
            }
            for r in results
        ]

    def details(
        self, media_type: str, item_id: str, rating_countries: Optional[list] = None
    ):
        cert_key = "content_ratings" if media_type == "tv" else "release_dates"
        append = f"keywords,external_ids,{cert_key}"
        data = self._get(
            f"/{media_type}/{item_id}",
            {"append_to_response": append, "language": "en-US"},
        )
        keywords = data.get("keywords", {})
        kw_list = keywords.get("keywords") or keywords.get("results") or []
        countries = set(rating_countries or ["US", "RU"])
        out = {
            "id": data.get("id"),
            "title": data.get("title") or data.get("name"),
            "description": data.get("overview"),
            "release_date": data.get("release_date") or data.get("first_air_date"),
            "genres": [g.get("name") for g in data.get("genres", [])],
            "keywords": [k.get("name") for k in kw_list],
            "vote_average": data.get("vote_average"),
            "vote_count": data.get("vote_count"),
            "runtime_min": data.get("runtime"),
            "status": data.get("status"),
            "external_ids": data.get("external_ids"),
            "poster_url": self._img(data.get("poster_path")),
            "backdrop_url": self._img(data.get("backdrop_path")),
        }
        raw_results = (data.get(cert_key) or {}).get("results") or []
        if media_type == "tv":
            out["number_of_seasons"] = data.get("number_of_seasons")
            out["number_of_episodes"] = data.get("number_of_episodes")
            out["content_ratings"] = [
                {"country": cr.get("iso_3166_1"), "rating": cr.get("rating")}
                for cr in raw_results
                if cr.get("iso_3166_1") in countries
            ]
        else:
            out["content_ratings"] = [
                {
                    "country": cr.get("iso_3166_1"),
                    "rating": next(
                        (
                            rd.get("certification")
                            for rd in cr.get("release_dates", [])
                            if rd.get("certification")
                        ),
                        None,
                    ),
                }
                for cr in raw_results
                if cr.get("iso_3166_1") in countries
            ]
        return out

    def screenshot_urls(self, media_type: str, item_id: str) -> list:
        """Small (w300) backdrop thumbnails only - posters are excluded since they're
        just alternate/foreign-language cover art duplicates, and the single main
        poster is already shown via get_media_details."""
        data = self._get(f"/{media_type}/{item_id}/images")
        return [
            self._thumb(b.get("file_path"))
            for b in data.get("backdrops", [])[:8]
            if b.get("file_path")
        ]

    def trailer_items(self, media_type: str, item_id: str) -> list:
        data = self._get(f"/{media_type}/{item_id}/videos", {"language": "en-US"})
        out = []
        for v in data.get("results", []):
            if v.get("site") == "YouTube":
                out.append(
                    {
                        "name": v.get("name"),
                        "type": v.get("type"),
                        "video_id": v.get("key"),
                    }
                )
        return out

    def credits(self, media_type: str, item_id: str):
        data = self._get(f"/{media_type}/{item_id}/credits")
        return {
            "cast": [
                {"name": c.get("name"), "character": c.get("character")}
                for c in data.get("cast", [])
            ],
            "crew": [
                {"name": c.get("name"), "job": c.get("job")}
                for c in data.get("crew", [])
            ],
        }

    def similar(self, media_type: str, item_id: str, limit: int = 10):
        data = self._get(f"/{media_type}/{item_id}/recommendations")
        results = data.get("results", [])[:limit]
        return [
            {
                "id": r.get("id"),
                "title": r.get("title") or r.get("name"),
                "poster_url": self._img(r.get("poster_path")),
            }
            for r in results
        ]

    def trending(
        self, media_type: str = "all", time_window: str = "week", limit: int = 10
    ):
        data = self._get(f"/trending/{media_type}/{time_window}")
        results = data.get("results", [])[:limit]
        return [
            {
                "id": r.get("id"),
                "title": r.get("title") or r.get("name"),
                "media_type": r.get("media_type"),
                "vote_average": r.get("vote_average"),
                "poster_url": self._img(r.get("poster_path")),
            }
            for r in results
        ]

    def season_details(self, tv_id: str, season_number: int):
        data = self._get(f"/tv/{tv_id}/season/{season_number}", {"language": "en-US"})
        return {
            "name": data.get("name"),
            "overview": data.get("overview"),
            "air_date": data.get("air_date"),
            "poster_url": self._img(data.get("poster_path")),
            "episodes": [
                {
                    "episode_number": e.get("episode_number"),
                    "name": e.get("name"),
                    "air_date": e.get("air_date"),
                    "vote_average": e.get("vote_average"),
                    "still_url": self._img(e.get("still_path")),
                }
                for e in data.get("episodes", [])
            ],
        }

    def episode_details(self, tv_id: str, season_number: int, episode_number: int):
        data = self._get(
            f"/tv/{tv_id}/season/{season_number}/episode/{episode_number}",
            {"language": "en-US"},
        )
        return {
            "name": data.get("name"),
            "overview": data.get("overview"),
            "air_date": data.get("air_date"),
            "vote_average": data.get("vote_average"),
            "still_url": self._img(data.get("still_path")),
        }

    def list_genres(self, media_type: str = "movie"):
        data = self._get(f"/genre/{media_type}/list", {"language": "en-US"})
        return data.get("genres", [])

    def discover(
        self,
        media_type: str,
        genre_ids: Optional[list] = None,
        year: Optional[int] = None,
        min_rating: Optional[float] = None,
        limit: int = 10,
        year_from: Optional[int] = None,
        year_to: Optional[int] = None,
    ):
        """Discover TMDB movies or shows by genre, year and rating, most popular first.

        :param media_type: "movie" or "tv".
        :param genre_ids: TMDB genre ids (all must match).
        :param year: Exact release year.
        :param min_rating: Minimum vote average (0-10), only items with 50+ votes.
        :param limit: Maximum number of items.
        :param year_from: First release year of a range (used when ``year`` is not set).
        :param year_to: Last release year of a range (used when ``year`` is not set).
        :return: Trimmed items.
        """
        params = {"language": "en-US", "sort_by": "popularity.desc"}
        if genre_ids:
            params["with_genres"] = ",".join(str(g) for g in genre_ids)
        if year:
            key = (
                "primary_release_year"
                if media_type == "movie"
                else "first_air_date_year"
            )
            params[key] = year
        else:
            date_key = (
                "primary_release_date" if media_type == "movie" else "first_air_date"
            )
            if year_from:
                params[f"{date_key}.gte"] = f"{year_from}-01-01"
            if year_to:
                params[f"{date_key}.lte"] = f"{year_to}-12-31"
        if min_rating:
            params["vote_average.gte"] = min_rating
            params["vote_count.gte"] = 50
        data = self._get(f"/discover/{media_type}", params)
        results = data.get("results", [])[:limit]
        return [
            {
                "id": r.get("id"),
                "title": r.get("title") or r.get("name"),
                "release_date": r.get("release_date") or r.get("first_air_date"),
                "vote_average": r.get("vote_average"),
                "poster_url": self._img(r.get("poster_path")),
            }
            for r in results
        ]


class HardcoverAdapter:
    name = "hardcover"
    BASE = "https://api.hardcover.app/v1/graphql"

    def __init__(self, token: Optional[str]):
        self.token = token
        self.session = _session_with_retry()

    def _query(self, query: str, variables=None):
        if not self.token:
            raise ValueError("hardcover_api_token required in UserValves")
        auth = (
            self.token
            if self.token.lower().startswith("bearer")
            else f"Bearer {self.token}"
        )
        r = self.session.post(
            self.BASE,
            json={"query": query, "variables": variables or {}},
            headers={"Authorization": auth, "Content-Type": "application/json"},
            timeout=15,
        )
        r.raise_for_status()
        data = r.json()
        if "errors" in data:
            raise ValueError(str(data["errors"]))
        return data.get("data")

    @staticmethod
    def _image_url(image) -> Optional[str]:
        """Return the URL of a Hardcover search-document image.

        The search index stores the cover as an object (url, width, height, color), not a plain URL.

        :param image: The ``image`` field of a search document: a dict, a URL string or None.
        :return: The image URL, or None.
        """
        if isinstance(image, dict):
            return image.get("url")
        return image or None

    def search(self, query: str, limit: int = 10):
        gql = """
        query Search($q: String!, $limit: Int!) {
          search(query: $q, query_type: "Book", per_page: $limit) { results }
        }
        """
        data = self._query(gql, {"q": query, "limit": limit})
        raw = data.get("search", {}).get("results")
        hits = (raw or {}).get("hits", raw) if isinstance(raw, dict) else raw
        if not isinstance(hits, list):
            raise ValueError(
                f"unexpected response structure from hardcover search: {type(hits).__name__}"
            )
        out = []
        for h in hits:
            doc = h.get("document", h) if isinstance(h, dict) else h
            out.append(
                {
                    "id": doc.get("id"),
                    "title": doc.get("title"),
                    "author": doc.get("author_names"),
                    "release_year": doc.get("release_year"),
                    "rating": doc.get("rating"),
                    "poster_url": self._image_url(doc.get("image")),
                }
            )
        return out

    def _fetch_book(self, book_id: str) -> dict:
        gql = """
        query BookDetails($id: Int!) {
          books(where: {id: {_eq: $id}}) {
            id title description pages release_date rating
            image { url }
            contributions { author { id name } }
            editions { isbn_13 publisher { name } }
          }
        }
        """
        data = self._query(gql, {"id": int(book_id)})
        books = data.get("books") if data else None
        if not books:
            raise ValueError("book not found")
        return books[0]

    def details(self, book_id: str):
        b = self._fetch_book(book_id)
        return {
            "id": b.get("id"),
            "title": b.get("title"),
            "description": b.get("description"),
            "pages": b.get("pages"),
            "release_date": b.get("release_date"),
            "rating": b.get("rating"),
            "authors": [
                c.get("author", {}).get("name") for c in b.get("contributions", [])
            ],
            "publisher": next(
                (
                    e.get("publisher", {}).get("name")
                    for e in b.get("editions", [])
                    if e.get("publisher")
                ),
                None,
            ),
            "isbn_13": next(
                (e.get("isbn_13") for e in b.get("editions", []) if e.get("isbn_13")),
                None,
            ),
            "poster_url": (b.get("image") or {}).get("url"),
        }

    def screenshot_urls(self, book_id: str) -> list:
        """Hardcover only exposes a single cover image, already shown via get_media_details."""
        return []

    def credits(self, book_id: str):
        b = self._fetch_book(book_id)
        return {
            "authors": [
                c.get("author", {}).get("name") for c in b.get("contributions", [])
            ]
        }

    def trending(self, limit: int = 10):
        gql = """
        query Trending($limit: Int!) {
          books(order_by: {users_count: desc}, limit: $limit) { id title users_count rating image { url } }
        }
        """
        data = self._query(gql, {"limit": limit})
        return [
            {
                "id": b.get("id"),
                "title": b.get("title"),
                "readers": b.get("users_count"),
                "rating": b.get("rating"),
                "poster_url": (b.get("image") or {}).get("url"),
            }
            for b in data.get("books", [])
        ]

    def author_books(self, author_name: str, limit: int = 10):
        gql = """
        query AuthorBooks($name: String!, $limit: Int!) {
          authors(where: {name: {_ilike: $name}}) {
            id name
            contributions(limit: $limit) { book { id title release_date rating } }
          }
        }
        """
        data = self._query(gql, {"name": f"%{author_name}%", "limit": limit})
        return data.get("authors")


class ComicVineAdapter:
    name = "comicvine"
    BASE = "https://comicvine.gamespot.com/api"
    RESOURCE_PREFIX = {
        "volume": "4050",
        "issue": "4000",
        "character": "4005",
        "person": "4040",
        "publisher": "4010",
        "story_arc": "4045",
    }

    def __init__(self, api_key: Optional[str]):
        self.api_key = api_key
        self.session = _session_with_retry()

    def _get(self, path, params=None):
        if not self.api_key:
            raise ValueError("comicvine_api_key required in UserValves")
        p = dict(params or {})
        p.update({"api_key": self.api_key, "format": "json"})
        r = self.session.get(
            f"{self.BASE}{path}",
            params=p,
            headers={"User-Agent": "OpenWebUI-MediaTool/1.0"},
            timeout=10,
        )
        r.raise_for_status()
        return r.json()

    def search(
        self, query: str, resources: str = "volume,issue,character", limit: int = 10
    ):
        data = self._get(
            "/search/", {"query": query, "resources": resources, "limit": limit}
        )
        results = data.get("results", [])
        return [
            {
                "id": r.get("id"),
                "name": r.get("name") or r.get("volume", {}).get("name"),
                "resource_type": r.get("resource_type"),
                "start_year": r.get("start_year"),
                "deck": _short(r.get("deck")),
                "poster_url": (r.get("image") or {}).get("small_url"),
            }
            for r in results
        ]

    def _fetch(self, resource_type: str, resource_id: str) -> dict:
        prefix = self.RESOURCE_PREFIX.get(resource_type)
        if not prefix:
            raise ValueError(
                f"unknown resource_type: {resource_type}. Use one of {list(self.RESOURCE_PREFIX)}"
            )
        return self._get(f"/{resource_type}/{prefix}-{resource_id}/").get("results", {})

    def details(self, resource_type: str, resource_id: str):
        data = self._fetch(resource_type, resource_id)
        return {
            "id": data.get("id"),
            "name": data.get("name"),
            "description": _clean_html(data.get("description") or data.get("deck")),
            "start_year": data.get("start_year"),
            "count_of_issues": data.get("count_of_issues"),
            "publisher": (data.get("publisher") or {}).get("name"),
            "poster_url": (data.get("image") or {}).get("medium_url"),
        }

    def screenshot_urls(self, resource_type: str, resource_id: str) -> list:
        """ComicVine's 'image' object holds different resolutions of the SAME cover,
        not distinct screenshots, so there is no separate gallery to show here."""
        return []

    def volume_issues(self, volume_id: str, limit: int = 50):
        data = self._get(
            "/issues/",
            {
                "filter": f"volume:{volume_id}",
                "limit": limit,
                "sort": "issue_number:asc",
            },
        )
        return [
            {
                "id": i.get("id"),
                "issue_number": i.get("issue_number"),
                "name": i.get("name"),
                "cover_date": i.get("cover_date"),
            }
            for i in data.get("results", [])
        ]


class IGDBAdapter:
    name = "igdb"
    BASE = "https://api.igdb.com/v4"

    def __init__(self, client_id: Optional[str], client_secret: Optional[str]):
        self.client_id = client_id
        self.client_secret = client_secret
        self.session = _session_with_retry()

    def _get_token(self) -> str:
        if not self.client_id or not self.client_secret:
            raise ValueError(
                "igdb_client_id and igdb_client_secret required in UserValves"
            )
        now = time.time()
        cached = _igdb_token_cache.get(self.client_id)
        if cached and cached["expires_at"] > now + 60:
            return cached["access_token"]
        # Credentials go in the form body, not the URL: URLs end up in error messages and proxy logs.
        r = self.session.post(
            "https://id.twitch.tv/oauth2/token",
            data={
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "grant_type": "client_credentials",
            },
            timeout=10,
        )
        r.raise_for_status()
        data = r.json()
        _igdb_token_cache[self.client_id] = {
            "access_token": data["access_token"],
            "expires_at": now + data.get("expires_in", 3600),
        }
        return data["access_token"]

    def _post(self, endpoint: str, body: str):
        token = self._get_token()
        r = self.session.post(
            f"{self.BASE}/{endpoint}",
            headers={
                "Client-ID": self.client_id,
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
            },
            data=body,
            timeout=10,
        )
        r.raise_for_status()
        return r.json()

    @staticmethod
    def _cover_url(cover, size="t_cover_big"):
        if not cover or not cover.get("url"):
            return None
        url = cover["url"]
        if url.startswith("//"):
            url = "https:" + url
        return url.replace("t_thumb", size)

    def search(self, query: str, limit: int = 10):
        """Search IGDB games by name.

        :param query: Game title; quotes and backslashes are escaped for the Apicalypse string.
        :param limit: Maximum number of results.
        :return: Trimmed results with an ISO release date.
        """
        # A raw '"' in the title would end the Apicalypse string and break the query.
        safe_query = query.replace("\\", "\\\\").replace('"', '\\"')
        body = f'search "{safe_query}"; fields name,summary,first_release_date,rating,genres.name,cover.url; limit {int(limit)};'
        data = self._post("games", body)
        return [
            {
                "id": g.get("id"),
                "name": g.get("name"),
                "release_date": _unix_to_date(g.get("first_release_date")),
                "summary": _short(g.get("summary")),
                "rating": g.get("rating"),
                "genres": [x.get("name") for x in g.get("genres", [])],
                "poster_url": self._cover_url(g.get("cover")),
            }
            for g in data
        ]

    def _fetch(self, game_id: str) -> dict:
        """Return the full IGDB game record, cached for _IGDB_CACHE_TTL seconds.

        :param game_id: Numeric IGDB game id.
        :return: The raw game record.
        :raises ValueError: If the id is not numeric or the game does not exist.
        """
        game_id = _igdb_id(game_id)
        cached = _igdb_game_cache.get(str(game_id))
        if cached and (time.time() - cached[0] < _IGDB_CACHE_TTL):
            return cached[1]
        body = (
            f"where id = {game_id}; "
            "fields name,summary,storyline,first_release_date,rating,rating_count,"
            "genres.name,platforms.name,involved_companies.company.name,involved_companies.developer,"
            "involved_companies.publisher,cover.url,screenshots.url,videos.video_id,videos.name,"
            "similar_games.name,similar_games.id,similar_games.cover.url;"
        )
        data = self._post("games", body)
        if not data:
            raise ValueError("game not found")
        game = data[0]
        _igdb_game_cache[str(game_id)] = (time.time(), game)
        return game

    def details(self, game_id: str):
        g = self._fetch(game_id)
        return {
            "id": g.get("id"),
            "name": g.get("name"),
            "description": g.get("summary"),
            "storyline": g.get("storyline"),
            "release_date": _unix_to_date(g.get("first_release_date")),
            "rating": g.get("rating"),
            "rating_count": g.get("rating_count"),
            "genres": [x.get("name") for x in g.get("genres", [])],
            "platforms": [x.get("name") for x in g.get("platforms", [])],
            "developers": [
                c.get("company", {}).get("name")
                for c in g.get("involved_companies", [])
                if c.get("developer")
            ],
            "publishers": [
                c.get("company", {}).get("name")
                for c in g.get("involved_companies", [])
                if c.get("publisher")
            ],
            "poster_url": self._cover_url(g.get("cover")),
        }

    def screenshot_urls(self, game_id: str) -> list:
        """Small (t_screenshot_med) in-game screenshots only - box art/cover is already
        shown via get_media_details."""
        g = self._fetch(game_id)
        return [
            self._cover_url(s, "t_screenshot_med")
            for s in g.get("screenshots", [])
            if s
        ]

    def trailer_items(self, game_id: str) -> list:
        g = self._fetch(game_id)
        return [
            {"name": v.get("name"), "video_id": v.get("video_id")}
            for v in g.get("videos", [])
            if v.get("video_id")
        ]

    def credits(self, game_id: str):
        g = self._fetch(game_id)
        return {
            "developers": [
                c.get("company", {}).get("name")
                for c in g.get("involved_companies", [])
                if c.get("developer")
            ],
            "publishers": [
                c.get("company", {}).get("name")
                for c in g.get("involved_companies", [])
                if c.get("publisher")
            ],
        }

    def similar(self, game_id: str, limit: int = 10):
        g = self._fetch(game_id)
        return [
            {
                "id": s.get("id"),
                "name": s.get("name"),
                "poster_url": self._cover_url(s.get("cover")),
            }
            for s in g.get("similar_games", [])[:limit]
        ]

    def popular(self, limit: int = 10):
        body = f"fields name,rating,rating_count,cover.url; sort rating_count desc; limit {limit}; where rating_count > 50;"
        data = self._post("games", body)
        return [
            {
                "id": g.get("id"),
                "name": g.get("name"),
                "rating": g.get("rating"),
                "poster_url": self._cover_url(g.get("cover")),
            }
            for g in data
        ]

    def upcoming(self, limit: int = 10):
        now_ts = int(time.time())
        body = f"fields name,first_release_date,hypes,cover.url; where first_release_date > {now_ts}; sort hypes desc; limit {limit};"
        data = self._post("games", body)
        return [
            {
                "id": g.get("id"),
                "name": g.get("name"),
                "release_date": _unix_to_date(g.get("first_release_date")),
                "poster_url": self._cover_url(g.get("cover")),
            }
            for g in data
        ]

    def list_genres(self):
        body = "fields id,name; limit 50;"
        return self._post("genres", body)

    def discover(
        self,
        genre_ids: Optional[list] = None,
        year_from: Optional[int] = None,
        year_to: Optional[int] = None,
        min_rating: Optional[float] = None,
        limit: int = 10,
    ):
        clauses = ["rating_count > 0"]
        if genre_ids:
            clauses.append(f"genres = ({','.join(str(g) for g in genre_ids)})")
        if year_from:
            ts = int(time.mktime((year_from, 1, 1, 0, 0, 0, 0, 0, 0)))
            clauses.append(f"first_release_date >= {ts}")
        if year_to:
            ts = int(time.mktime((year_to, 12, 31, 23, 59, 59, 0, 0, 0)))
            clauses.append(f"first_release_date <= {ts}")
        if min_rating:
            clauses.append(f"rating >= {min_rating}")
        where = f"where {' & '.join(clauses)};"
        body = f"fields name,rating,first_release_date,cover.url; {where} sort rating_count desc; limit {limit};"
        data = self._post("games", body)
        return [
            {
                "id": g.get("id"),
                "name": g.get("name"),
                "rating": g.get("rating"),
                "release_date": _unix_to_date(g.get("first_release_date")),
                "poster_url": self._cover_url(g.get("cover")),
            }
            for g in data
        ]


class MusicBrainzAdapter:
    """
    Canonical metadata source for music: releases, track lists, artist relationships,
    MBIDs. No cover art of its own - covers come from the Cover Art Archive, keyed by
    release MBID (a companion service, not a separate credential). No trending/popularity
    data - use ListenBrainz (ListenBrainzAdapter) for that.

    Rate limit: MusicBrainz enforces 1 request/second per IP with NO way to raise it via
    API key, and going over it returns HTTP 503 for ALL subsequent calls, not a graceful
    slowdown. Every request goes through the module-level _throttle_musicbrainz() lock so
    calls are serialized and paced correctly even across concurrent tool invocations.
    A descriptive User-Agent is required by MusicBrainz's usage policy - generic library
    defaults are blocked.
    """

    name = "musicbrainz"
    BASE = "https://musicbrainz.org/ws/2"
    COVERART_BASE = "https://coverartarchive.org"
    USER_AGENT = "OpenWebUI-MediaTool/1.0 (contact: admin@example.com)"

    def __init__(self, contact_email: Optional[str] = None):
        self.session = _session_with_retry()
        self.user_agent = (
            f"OpenWebUI-MediaTool/1.0 ({contact_email})"
            if contact_email
            else self.USER_AGENT
        )

    def _get(self, path: str, params: dict, base: Optional[str] = None):
        _throttle_musicbrainz()
        p = dict(params)
        p["fmt"] = "json"
        r = self.session.get(
            f"{base or self.BASE}{path}",
            params=p,
            headers={"User-Agent": self.user_agent},
            timeout=10,
        )
        r.raise_for_status()
        return r.json()

    def _coverart_images(self, mbid: str, kind: str = "release") -> list:
        """Return the raw Cover Art Archive image list (front/back/booklet etc).

        :param mbid: Release MBID, or release-group MBID when ``kind`` is "release-group".
        :param kind: "release" or "release-group".
        :return: The ``images`` list, or [] when there is no art or the archive is unreachable.
        """
        _throttle_musicbrainz()
        try:
            r = self.session.get(
                f"{self.COVERART_BASE}/{kind}/{mbid}",
                headers={"User-Agent": self.user_agent},
                timeout=10,
            )
            if r.status_code == 404:
                return []
            r.raise_for_status()
            return r.json().get("images", [])
        except requests.RequestException:
            # Cover art is optional: a details call must not fail because the archive is down.
            return []

    @staticmethod
    def _image_size(image: dict, size: str) -> Optional[str]:
        """Return a thumbnail URL of a Cover Art Archive image, or the original as a fallback.

        Originals are often several megabytes and thousands of pixels wide, so the poster uses
        the 500 px thumbnail and the gallery the 250 px one.

        :param image: One entry of the archive's ``images`` list.
        :param size: Thumbnail key: "250", "500" or "1200".
        :return: The image URL, or None.
        """
        thumbs = image.get("thumbnails") or {}
        legacy = {"250": "small", "500": "large"}.get(size)
        return thumbs.get(size) or (thumbs.get(legacy) if legacy else None) or image.get("image")

    def _cover_url(
        self, release_mbid: str, release_group_mbid: Optional[str] = None
    ) -> Optional[str]:
        """Return the front cover (500 px) of a release, or of its release group.

        Many releases of an album have no art of their own; the release group then holds the
        cover chosen for the whole album.

        :param release_mbid: Release MBID.
        :param release_group_mbid: Release-group MBID used when the release has no art.
        :return: The cover URL, or None.
        """
        images = self._coverart_images(release_mbid)
        if not images and release_group_mbid:
            images = self._coverart_images(release_group_mbid, "release-group")
        front = next(
            (i for i in images if i.get("front")), images[0] if images else None
        )
        return self._image_size(front, "500") if front else None

    @staticmethod
    def _artist_credit(credits: list) -> str:
        """Join a MusicBrainz artist credit with its own join phrases ("A feat. B", "A & B").

        :param credits: The ``artist-credit`` list of a release or recording.
        :return: The credited artist line.
        """
        return "".join(
            f"{c.get('name', '')}{c.get('joinphrase', '')}" for c in credits or []
        ).strip()

    def search(self, entity: str, query: str, limit: int = 10):
        """entity: 'artist', 'release' (album), or 'recording' (track)."""
        if entity not in ("artist", "release", "recording"):
            raise ValueError("entity must be one of 'artist', 'release', 'recording'")
        data = self._get(f"/{entity}", {"query": query, "limit": limit})
        items = data.get(f"{entity}s", [])
        out = []
        for it in items:
            entry = {"id": it.get("id"), "score": it.get("score")}
            if entity == "artist":
                entry["name"] = it.get("name")
                entry["type"] = it.get("type")
                entry["country"] = it.get("country")
                entry["disambiguation"] = it.get("disambiguation")
            elif entity == "release":
                entry["title"] = it.get("title")
                entry["artist"] = self._artist_credit(it.get("artist-credit", []))
                entry["date"] = it.get("date")
                entry["country"] = it.get("country")
            else:
                entry["title"] = it.get("title")
                entry["artist"] = self._artist_credit(it.get("artist-credit", []))
                entry["length_ms"] = it.get("length")
            out.append(entry)
        return out

    def artist_details(self, artist_mbid: str):
        data = self._get(
            f"/artist/{artist_mbid}",
            {"inc": "release-groups+tags+url-rels"},
        )
        return {
            "id": data.get("id"),
            "name": data.get("name"),
            "type": data.get("type"),
            "country": data.get("country"),
            "life_span": data.get("life-span"),
            "disambiguation": data.get("disambiguation"),
            "tags": [t.get("name") for t in data.get("tags", [])],
            "release_groups": [
                {
                    "id": rg.get("id"),
                    "title": rg.get("title"),
                    "primary_type": rg.get("primary-type"),
                    "first_release_date": rg.get("first-release-date"),
                }
                for rg in data.get("release-groups", [])
            ],
            "urls": [
                u.get("url", {}).get("resource")
                for u in data.get("relations", [])
                if u.get("url")
            ],
        }

    def release_details(self, release_mbid: str):
        data = self._get(
            f"/release/{release_mbid}",
            {"inc": "artist-credits+recordings+labels+release-groups"},
        )
        media = data.get("media", [])
        tracks = []
        for m in media:
            for t in m.get("tracks", []):
                tracks.append(
                    {
                        "position": t.get("position"),
                        "title": t.get("title"),
                        "length_ms": t.get("length"),
                    }
                )
        release_group_id = (data.get("release-group") or {}).get("id")
        return {
            "id": data.get("id"),
            "title": data.get("title"),
            "artist": self._artist_credit(data.get("artist-credit", [])),
            "date": data.get("date"),
            "country": data.get("country"),
            "status": data.get("status"),
            "labels": [
                (li.get("label") or {}).get("name") for li in data.get("label-info", [])
            ],
            "release_group_id": release_group_id,
            "track_count": sum(m.get("track-count", 0) for m in media),
            "tracks": tracks,
            "cover_url": self._cover_url(release_mbid, release_group_id),
        }

    def screenshot_urls(self, release_mbid: str) -> list:
        """Return 250 px thumbnails of the non-front Cover Art Archive images.

        Back cover, booklet, medium etc form the extra gallery; the front cover is already
        shown via get_music_album_details.

        :param release_mbid: Release MBID.
        :return: Thumbnail URLs.
        """
        images = self._coverart_images(release_mbid)
        return [
            self._image_size(i, "250")
            for i in images
            if not i.get("front") and self._image_size(i, "250")
        ]


class ListenBrainzAdapter:
    """
    Popularity and taste-signal source for music, in place of Last.fm (every Last.fm API
    method needs a paid Pro plan since 2026-12-01): similar artists, an artist's most
    listened tracks, and sitewide charts. Everything is keyed by MusicBrainz MBIDs, so
    it pairs with MusicBrainzAdapter (search_music gives the artist MBID). These
    read-only calls need no key. ListenBrainz has no artist photos.
    """

    name = "listenbrainz"
    BASE = "https://api.listenbrainz.org/1"
    LABS_BASE = "https://labs.api.listenbrainz.org"
    COVERART_BASE = "https://coverartarchive.org"
    # The similar-artists dataset that the ListenBrainz website uses for its own artist pages.
    SIMILAR_ALGORITHM = "session_based_days_7500_session_300_contribution_5_threshold_10_limit_100_filter_True_skip_30"
    # Time range of the sitewide charts: last full week, like TMDB trending.
    STATS_RANGE = "week"

    def __init__(self, contact_email: Optional[str] = None):
        self.session = _session_with_retry()
        self.user_agent = (
            f"OpenWebUI-MediaTool/1.0 ({contact_email})"
            if contact_email
            else MusicBrainzAdapter.USER_AGENT
        )

    @staticmethod
    def _mbid(value: str) -> str:
        """Return a normalized MBID, or raise ValueError for anything else.

        :param value: The artist id as passed by the model.
        :return: The lower-case MBID.
        :raises ValueError: If ``value`` is not a UUID (for example a plain artist name).
        """
        mbid = str(value).strip().lower()
        if not _MBID_RE.match(mbid):
            raise ValueError(
                f"artist must be a MusicBrainz artist MBID, got {value!r}; "
                "call search_music(entity='artist') first to get it"
            )
        return mbid

    def _get(self, url: str, params: Optional[dict] = None):
        """GET a ListenBrainz endpoint and return its JSON.

        :param url: Full endpoint URL.
        :param params: Query parameters.
        :return: Parsed JSON, or None when the endpoint has no data yet (HTTP 204).
        :raises ValueError: If the answer is not JSON (for example an anti-bot page).
        """
        r = self.session.get(
            url,
            params=params or {},
            headers={"User-Agent": self.user_agent, "Accept": "application/json"},
            timeout=15,
        )
        r.raise_for_status()
        if r.status_code == 204 or not r.content:
            return None
        if "json" not in r.headers.get("Content-Type", ""):
            raise ValueError(
                "listenbrainz returned a non-JSON page (possibly an anti-bot check)"
            )
        return r.json()

    def _cover(self, release_mbid: Optional[str], caa_id) -> Optional[str]:
        """Build a 250 px Cover Art Archive thumbnail URL from ListenBrainz's caa fields.

        :param release_mbid: ``caa_release_mbid`` of the item.
        :param caa_id: ``caa_id`` of the item.
        :return: The thumbnail URL, or None when the item has no cover.
        """
        if not release_mbid or not caa_id:
            return None
        return f"{self.COVERART_BASE}/release/{release_mbid}/{caa_id}-250.jpg"

    def similar_artists(self, artist_mbid: str, limit: int = 10):
        """Return artists similar to one artist, best match first.

        :param artist_mbid: MusicBrainz artist MBID.
        :param limit: Maximum number of artists.
        :return: Artists with their MBID and a 0-1 match (raw score scaled by the best one).
        """
        mbid = self._mbid(artist_mbid)
        data = self._get(
            f"{self.LABS_BASE}/similar-artists/json",
            {"artist_mbids": mbid, "algorithm": self.SIMILAR_ALGORITHM},
        )
        items = [a for a in data or [] if a.get("artist_mbid") != mbid]
        items.sort(key=lambda a: float(a.get("score") or 0), reverse=True)
        top = float(items[0].get("score") or 0) if items else 0
        return [
            {
                "id": a.get("artist_mbid"),
                "name": a.get("name"),
                "match": round(float(a.get("score") or 0) / top, 3) if top else None,
            }
            for a in items[:limit]
        ]

    def top_tracks(self, artist_mbid: str, limit: int = 10):
        """Return an artist's most listened recordings on ListenBrainz.

        :param artist_mbid: MusicBrainz artist MBID.
        :param limit: Maximum number of tracks.
        :return: Tracks with listen and listener counts and a cover thumbnail.
        """
        mbid = self._mbid(artist_mbid)
        data = self._get(f"{self.BASE}/popularity/top-recordings-for-artist/{mbid}")
        return [
            {
                "id": t.get("recording_mbid"),
                "name": t.get("recording_name"),
                "release": t.get("release_name"),
                "length_ms": t.get("length"),
                "listen_count": t.get("total_listen_count"),
                "listeners": t.get("total_user_count"),
                "poster_url": self._cover(t.get("caa_release_mbid"), t.get("caa_id")),
            }
            for t in (data or [])[:limit]
        ]

    def trending_tracks(self, limit: int = 10):
        """Return the sitewide most listened recordings of the last week.

        :param limit: Maximum number of tracks.
        :return: Tracks with artist and listen count.
        """
        data = self._get(
            f"{self.BASE}/stats/sitewide/recordings",
            {"count": limit, "range": self.STATS_RANGE},
        )
        tracks = ((data or {}).get("payload") or {}).get("recordings", [])
        return [
            {
                "id": t.get("recording_mbid") or None,
                "name": t.get("track_name"),
                "artist": t.get("artist_name"),
                "release": t.get("release_name"),
                "listen_count": t.get("listen_count"),
            }
            for t in tracks[:limit]
        ]

    def trending_artists(self, limit: int = 10):
        """Return the sitewide most listened artists of the last week.

        :param limit: Maximum number of artists.
        :return: Artists with MBID (when known) and listen count.
        """
        data = self._get(
            f"{self.BASE}/stats/sitewide/artists",
            {"count": limit, "range": self.STATS_RANGE},
        )
        artists = ((data or {}).get("payload") or {}).get("artists", [])
        return [
            {
                "id": a.get("artist_mbid"),
                "name": a.get("artist_name"),
                "listen_count": a.get("listen_count"),
            }
            for a in artists[:limit]
        ]


# ==================================================================
#                       OPENWEBUI TOOL WRAPPER
# ==================================================================


class Tools:
    class Valves(BaseModel):
        max_images: int = Field(
            default=4,
            description="Max number of screenshots included per get_media_images call",
        )
        max_videos: int = Field(
            default=2,
            description="Max number of trailers included per get_media_videos call",
        )
        screenshot_grid_columns: int = Field(
            default=4,
            description="Number of columns in the compact screenshot markdown table",
        )

    class UserValves(BaseModel):
        steam_api_key: str = Field(
            default="", description="Steam Web API key (steamcommunity.com/dev/apikey)"
        )
        steam_id: str = Field(
            default="",
            description="Your 64-bit SteamID, required for library/achievements",
        )
        tmdb_api_key: str = Field(default="", description="TMDB API key (v3 auth)")
        tmdb_bearer_token: str = Field(
            default="", description="TMDB API read access token (v4 auth, preferred)"
        )
        tmdb_content_rating_countries: str = Field(
            default="US,RU",
            description="Comma-separated ISO country codes for content/certification ratings, e.g. 'US,RU,DE'",
        )
        hardcover_api_token: str = Field(
            default="", description="Hardcover.app personal API token"
        )
        comicvine_api_key: str = Field(default="", description="ComicVine API key")
        igdb_client_id: str = Field(default="", description="Twitch/IGDB Client ID")
        igdb_client_secret: str = Field(
            default="", description="Twitch/IGDB Client Secret"
        )
        musicbrainz_contact_email: str = Field(
            default="",
            description="Contact email used in the MusicBrainz/ListenBrainz User-Agent header, required by their usage policy (no API key needed otherwise)",
        )

    def __init__(self):
        self.valves = self.Valves()

    def _adapters(self, uv: "Tools.UserValves") -> dict:
        return {
            "steam": SteamAdapter(uv.steam_api_key or None, uv.steam_id or None),
            "tmdb": TMDBAdapter(uv.tmdb_api_key or None, uv.tmdb_bearer_token or None),
            "hardcover": HardcoverAdapter(uv.hardcover_api_token or None),
            "comicvine": ComicVineAdapter(uv.comicvine_api_key or None),
            "igdb": IGDBAdapter(
                uv.igdb_client_id or None, uv.igdb_client_secret or None
            ),
            "musicbrainz": MusicBrainzAdapter(uv.musicbrainz_contact_email or None),
            "listenbrainz": ListenBrainzAdapter(uv.musicbrainz_contact_email or None),
        }

    def _get_uv(self, __user__) -> "Tools.UserValves":
        try:
            return __user__["valves"]
        except Exception:
            return self.UserValves()

    # ===========================================================
    # SEARCH & TRENDING (short, list-style results)
    # ===========================================================

    def search_media(
        self,
        media_type: Literal["game", "movie", "tv", "book", "comic"],
        source: Literal["steam", "igdb", "tmdb", "hardcover", "comicvine"],
        query: str,
        limit: int = 10,
        __user__: dict = {},
    ) -> str:
        """
        Search for media items (games, movies, tv shows, books, comics) on the given source.
        Returns SHORT trimmed items (id, title, one-line blurb, rating, poster_url) since
        many results are returned at once. Use get_media_details for the full description
        of a specific item found here. For games, prefer source="igdb" first; if the title
        isn't there, retry with source="steam". For music, use search_music instead.
        :param media_type: kind of media - one of "game", "movie", "tv", "book", "comic"
        :param source: provider to query - one of "steam", "igdb", "tmdb", "hardcover", "comicvine"
        :param query: ONLY the title/name — do NOT include year, director, or other
        metadata in this string, they will break the match. If you need to filter
        by year, use discover_media instead.
        :param limit: max number of results to return (default 10)
        :return: JSON string with trimmed search results, or {"error": ..., "error_code": ...}
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)

        def run():
            if source == "steam":
                return _ok(source, ad["steam"].search(query, limit))
            if source == "igdb":
                return _ok(source, ad["igdb"].search(query, limit))
            if source == "tmdb":
                return _ok(source, ad["tmdb"].search(media_type, query, limit))
            if source == "hardcover":
                return _ok(source, ad["hardcover"].search(query, limit))
            if source == "comicvine":
                return _ok(source, ad["comicvine"].search(query, limit=limit))
            raise ValueError(
                f"unsupported source '{source}' for media_type '{media_type}'"
            )

        return _call_adapter(source, run)

    def search_music(
        self,
        source: Literal["musicbrainz"],
        entity: Literal["artist", "album", "recording"],
        query: str,
        limit: int = 10,
        __user__: dict = {},
    ) -> str:
        """
        Search MusicBrainz for music (artists, albums, or individual recordings/tracks).
        Returns the canonical MBIDs needed by every other music tool:
        get_music_artist_details, get_music_album_details, get_media_images,
        get_similar_artists and get_artist_top_tracks.
        :param source: provider - always "musicbrainz"
        :param entity: kind of music item - "artist", "album", or "recording"
        :param query: free-text search query (artist/album/track name)
        :param limit: max number of results to return (default 10)
        :return: JSON string with trimmed search results, or {"error": ..., "error_code": ...}
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)

        def run():
            if source == "musicbrainz":
                mb_entity = "release" if entity == "album" else entity
                return _ok(source, ad["musicbrainz"].search(mb_entity, query, limit))
            raise ValueError(f"unsupported source '{source}', use 'musicbrainz'")

        return _call_adapter(source, run)

    def get_trending(
        self,
        source: Literal["steam", "igdb", "tmdb", "hardcover", "listenbrainz"],
        media_type: Literal["movie", "tv", "all"] = "all",
        music_entity: Literal["track", "artist"] = "track",
        limit: int = 10,
        __user__: dict = {},
    ) -> str:
        """
        Get trending / popular / top-selling items from a source. ComicVine and MusicBrainz
        have no such endpoint (MusicBrainz is a metadata catalog, not a popularity tracker -
        use source="listenbrainz" for music charts: most listened tracks or artists of the
        last week across ListenBrainz).
        :param source: provider - one of "steam", "igdb", "tmdb", "hardcover", "listenbrainz"
        :param media_type: only used for tmdb: "movie", "tv" or "all"
        :param music_entity: only used for listenbrainz: "track" or "artist" chart
        :param limit: max number of results
        :return: JSON string with trimmed trending items, or {"error": ..., "error_code": ...}
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)

        def run():
            if source == "steam":
                return _ok(source, ad["steam"].popular(limit))
            if source == "igdb":
                return _ok(source, ad["igdb"].popular(limit))
            if source == "tmdb":
                return _ok(source, ad["tmdb"].trending(media_type, "week", limit))
            if source == "hardcover":
                return _ok(source, ad["hardcover"].trending(limit))
            if source == "listenbrainz":
                if music_entity == "artist":
                    return _ok(source, ad["listenbrainz"].trending_artists(limit))
                return _ok(source, ad["listenbrainz"].trending_tracks(limit))
            raise ValueError(f"trending not supported for source '{source}'")

        return _call_adapter(source, run)

    def list_genres(
        self,
        source: Literal["tmdb", "igdb"],
        media_type: Literal["movie", "tv"] = "movie",
        __user__: dict = {},
    ) -> str:
        """
        Get the list of official genres with their numeric IDs for a source. Call this
        BEFORE discover_media, since discover_media filters by genre_ids, not names.
        :param source: provider - one of "tmdb", "igdb"
        :param media_type: needed for tmdb only ("movie" or "tv" - each has its own genre list)
        :return: JSON string with a list of {"id": int, "name": str}, or an error
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)

        def run():
            if source == "tmdb":
                return _ok(source, ad["tmdb"].list_genres(media_type))
            if source == "igdb":
                return _ok(source, ad["igdb"].list_genres())
            raise ValueError(f"list_genres not supported for source '{source}'")

        return _call_adapter(source, run)

    def discover_media(
        self,
        source: Literal["tmdb", "igdb"],
        media_type: Literal["movie", "tv"] = "movie",
        genre_ids: Optional[list] = None,
        year: Optional[int] = None,
        year_from: Optional[int] = None,
        year_to: Optional[int] = None,
        min_rating: Optional[float] = None,
        limit: int = 10,
        __user__: dict = {},
    ) -> str:
        """
        Find items matching genre/year/rating filters, sorted by popularity. Only TMDB and
        IGDB support this (Steam/Hardcover/ComicVine/MusicBrainz/ListenBrainz have no
        discover-style endpoint). Call list_genres first to get valid genre_ids for the
        chosen source - genre IDs are NOT shared between tmdb and igdb.
        :param source: provider - one of "tmdb", "igdb"
        :param media_type: needed for tmdb only ("movie" or "tv")
        :param genre_ids: list of numeric genre ids from list_genres
        :param year: exact release year (for a range use year_from/year_to instead)
        :param year_from: minimum release year of a range
        :param year_to: maximum release year of a range
        :param min_rating: minimum average rating (0-10 for tmdb, 0-100 for igdb)
        :param limit: max number of results
        :return: JSON string with trimmed matching items, or an error
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)

        def run():
            if source == "tmdb":
                return _ok(
                    source,
                    ad["tmdb"].discover(
                        media_type,
                        genre_ids,
                        year,
                        min_rating,
                        limit,
                        year_from=year_from,
                        year_to=year_to,
                    ),
                )
            if source == "igdb":
                # IGDB filters by a range only; an exact year is the range year..year.
                return _ok(
                    source,
                    ad["igdb"].discover(
                        genre_ids,
                        year_from or year,
                        year_to or year,
                        min_rating,
                        limit,
                    ),
                )
            raise ValueError(f"discover_media not supported for source '{source}'")

        return _call_adapter(source, run)

    # ===========================================================
    # DETAILS (FULL description, no truncation, includes one poster)
    # ===========================================================

    def get_media_details(
        self,
        source: Literal["steam", "igdb", "tmdb", "hardcover", "comicvine"],
        item_id: str,
        media_type: Literal["game", "movie", "tv", "book", "comic"] = "game",
        comicvine_resource_type: Literal[
            "volume", "issue", "character", "person", "publisher", "story_arc"
        ] = "volume",
        __user__: dict = {},
    ) -> str:
        """
        Fetch FULL details for a single media item by its provider-specific ID: complete
        untruncated description, rating, genres, dates, external ids, keywords/content
        ratings where available, PLUS a "poster_display_markdown" field with a single
        ready-to-paste cover image (pure Markdown ![poster](url), no HTML) - paste it
        verbatim into your reply near the details text so the user sees exactly one cover
        automatically, without any extra tool call. Heavy sub-resources (extra
        screenshots, videos, credits, similar items) are NOT included here - use
        get_media_images / get_media_videos / get_media_credits / get_similar_media for
        those. For music, use get_music_artist_details / get_music_album_details instead
        (they include the same poster_display_markdown field).
        For games: IGDB is the primary source (richer metadata, cached for 5 minutes so
        repeated calls for the same game are fast). Steam is a secondary source, mainly
        useful for store-specific facts (price, DLCs, platforms) or when a game isn't
        listed on IGDB at all.
        :param source: provider - one of "steam", "igdb", "tmdb", "hardcover", "comicvine"
        :param item_id: the ID of the item on that provider (as returned by search_media)
        :param media_type: needed for tmdb to know if item_id is a "movie" or "tv" id
        :param comicvine_resource_type: needed only for comicvine to pick the resource endpoint
        :return: JSON string with full item details + poster_display_markdown, or {"error": ..., "error_code": ...}
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)

        def run():
            if source == "steam":
                return _ok(source, ad["steam"].details(item_id))
            if source == "igdb":
                return _ok(source, ad["igdb"].details(item_id))
            if source == "tmdb":
                if media_type not in ("movie", "tv"):
                    # The default "game" would call /game/{id}, which TMDB answers with 404.
                    raise ValueError(
                        "tmdb needs media_type='movie' or media_type='tv'"
                    )
                countries = [
                    c.strip()
                    for c in uv.tmdb_content_rating_countries.split(",")
                    if c.strip()
                ]
                return _ok(source, ad["tmdb"].details(media_type, item_id, countries))
            if source == "hardcover":
                return _ok(source, ad["hardcover"].details(item_id))
            if source == "comicvine":
                return _ok(
                    source, ad["comicvine"].details(comicvine_resource_type, item_id)
                )
            raise ValueError(f"unsupported source '{source}'")

        return _inject_poster_markdown(_call_adapter(source, run))

    def get_music_artist_details(
        self,
        source: Literal["musicbrainz"],
        artist_mbid: str,
        __user__: dict = {},
    ) -> str:
        """
        Get full details for a music artist from MusicBrainz: type, country, life span,
        tags, release-group discography and relationship URLs (official site, Wikidata,
        streaming pages). There is no artist photo: neither MusicBrainz nor ListenBrainz
        has one, so no poster_display_markdown is returned for artists.
        :param source: provider - always "musicbrainz"
        :param artist_mbid: the artist's MBID from search_music(entity="artist")
        :return: JSON string with artist details, or {"error": ..., "error_code": ...}
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)

        def run():
            if source == "musicbrainz":
                return _ok(source, ad["musicbrainz"].artist_details(artist_mbid))
            raise ValueError(f"unsupported source '{source}', use 'musicbrainz'")

        return _inject_poster_markdown(_call_adapter(source, run))

    def get_music_album_details(
        self,
        source: Literal["musicbrainz"],
        release_mbid: str,
        __user__: dict = {},
    ) -> str:
        """
        Get full details for an album/release from MusicBrainz, including its track list
        with exact lengths and label info, plus "poster_display_markdown" (pure Markdown
        image, paste verbatim into your reply to show one cover image automatically; the
        cover comes from the Cover Art Archive and may be missing).
        :param source: provider - always "musicbrainz"
        :param release_mbid: the release MBID from search_music(entity="album")
        :return: JSON string with album/release details + poster_display_markdown, or {"error": ..., "error_code": ...}
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)

        def run():
            if source == "musicbrainz":
                return _ok(source, ad["musicbrainz"].release_details(release_mbid))
            raise ValueError(f"unsupported source '{source}', use 'musicbrainz'")

        return _inject_poster_markdown(_call_adapter(source, run))

    def get_similar_artists(
        self,
        artist_mbid: str,
        limit: int = 10,
        __user__: dict = {},
    ) -> str:
        """
        Get artists similar to the given one from ListenBrainz (listening-session data,
        the same list the ListenBrainz website shows). Each result has the artist's MBID
        and a "match" from 0 to 1 (1 = the closest one in this list). An empty list is
        normal, not an error: about 15% of artists (mostly less-known ones) have no
        similar-artist data on ListenBrainz - say so to the user instead of retrying.
        :param artist_mbid: the artist's MusicBrainz MBID from search_music(entity="artist") - a plain name does not work
        :param limit: max number of similar artists to return
        :return: JSON string with similar artists, or {"error": ..., "error_code": ...}
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)
        return _call_adapter(
            "listenbrainz",
            lambda: _ok(
                "listenbrainz", ad["listenbrainz"].similar_artists(artist_mbid, limit)
            ),
        )

    def get_artist_top_tracks(
        self,
        artist_mbid: str,
        limit: int = 10,
        __user__: dict = {},
    ) -> str:
        """
        Get an artist's most listened tracks on ListenBrainz, with listen and listener
        counts.
        :param artist_mbid: the artist's MusicBrainz MBID from search_music(entity="artist") - a plain name does not work
        :param limit: max number of tracks to return
        :return: JSON string with top tracks, or {"error": ..., "error_code": ...}
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)
        return _call_adapter(
            "listenbrainz",
            lambda: _ok(
                "listenbrainz", ad["listenbrainz"].top_tracks(artist_mbid, limit)
            ),
        )

    # ===========================================================
    # SCREENSHOTS / GALLERY - pure-markdown table, no raw HTML
    # ===========================================================

    def get_media_images(
        self,
        source: Literal[
            "steam", "igdb", "tmdb", "hardcover", "comicvine", "musicbrainz"
        ],
        item_id: str,
        media_type: Literal["movie", "tv"] = "movie",
        comicvine_resource_type: Literal[
            "volume", "issue", "character", "person", "publisher", "story_arc"
        ] = "volume",
        __user__: dict = {},
    ) -> str:
        """
        Get ADDITIONAL screenshots/gallery art for a media item (NOT the poster/cover -
        that is already included automatically via get_media_details' poster_display_markdown,
        so don't call this tool just to re-show the same cover). Returns a
        "display_markdown" field: a pure GFM Markdown TABLE with small thumbnail-sized
        images placed side-by-side in cells (capped at 4 by default via the max_images
        admin valve, kept intentionally small so the gallery stays compact and doesn't
        cause horizontal overflow). Paste display_markdown verbatim into your reply,
        exactly as returned, without wrapping it in a code block.
        Sources with only a single cover image and no separate gallery (hardcover,
        comicvine) will return an empty display_markdown with count=0 - that's
        expected, not an error; the cover was already shown via get_media_details.
        For games: Steam and IGDB provide DIFFERENT screenshots (different capture sets) -
        not duplicates, call whichever (or both) you need.
        For music: source="musicbrainz" needs item_id=release MBID and returns any
        non-front Cover Art Archive images (back cover, booklet) if present.
        :param source: provider - one of "steam", "igdb", "tmdb", "hardcover", "comicvine", "musicbrainz"
        :param item_id: the ID of the item on that provider (release MBID for musicbrainz)
        :param media_type: needed for tmdb only ("movie" or "tv")
        :param comicvine_resource_type: needed only for comicvine
        :return: JSON with "display_markdown" (paste verbatim into your reply) and "count", or an error
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)
        cols = self.valves.screenshot_grid_columns

        def run():
            if source == "steam":
                urls = ad["steam"].screenshot_urls(item_id)
            elif source == "igdb":
                urls = ad["igdb"].screenshot_urls(item_id)
            elif source == "tmdb":
                urls = ad["tmdb"].screenshot_urls(media_type, item_id)
            elif source == "hardcover":
                urls = ad["hardcover"].screenshot_urls(item_id)
            elif source == "comicvine":
                urls = ad["comicvine"].screenshot_urls(comicvine_resource_type, item_id)
            elif source == "musicbrainz":
                urls = ad["musicbrainz"].screenshot_urls(item_id)
            else:
                raise ValueError(f"unsupported source '{source}'")

            urls = urls[: self.valves.max_images]
            if not urls:
                return _ok(source, {"display_markdown": "", "count": 0})
            return _ok(
                source,
                {
                    "display_markdown": _markdown_image_grid(urls, cols),
                    "count": len(urls),
                },
            )

        return _call_adapter(source, run)

    # ===========================================================
    # VIDEOS - YouTube iframe for tmdb/igdb (allowlisted embed),
    # clickable thumbnail link for steam (no YouTube id available)
    # ===========================================================

    def get_media_videos(
        self,
        source: Literal["steam", "igdb", "tmdb"],
        item_id: str,
        media_type: Literal["movie", "tv"] = "movie",
        __user__: dict = {},
    ) -> str:
        """
        Get trailers for a media item, up to the max_videos admin limit. Returns a
        "display_markdown" field you MUST paste verbatim into your reply so the trailer
        actually renders/links for the user - do NOT just describe the trailer.
        For tmdb/igdb, this is a real YouTube <iframe> embed (confirmed to render in
        this chat UI). For steam, since Steam serves DASH/HLS manifests rather than
        YouTube ids, it's a clickable thumbnail link instead (opens in a new tab, not
        an inline player) - this is expected behavior for Steam, not a missing feature.
        Neither MusicBrainz nor ListenBrainz provide video data.
        For GAMES specifically: call source="igdb" FIRST (real YouTube trailers, proper
        embed). Only if IGDB returns an error (game not found there - common for niche/
        indie/adult titles), retry with source="steam" as a FALLBACK.
        :param source: provider - one of "steam", "igdb", "tmdb"
        :param item_id: the ID of the item on that provider
        :param media_type: needed for tmdb only ("movie" or "tv")
        :return: JSON with "display_markdown" (paste verbatim into your reply) and "count", or an error
        """
        ad = self._adapters(self._get_uv(__user__))

        def run():
            if source == "steam":
                items = ad["steam"].trailer_items(item_id)[: self.valves.max_videos]
                content = "".join(
                    _markdown_video_link(
                        v.get("name"), v.get("thumbnail"), v.get("url")
                    )
                    for v in items
                )
                count = len(items)
            elif source == "igdb":
                items = ad["igdb"].trailer_items(item_id)[: self.valves.max_videos]
                content = "".join(
                    _youtube_iframe(v.get("video_id"), v.get("name", ""))
                    for v in items
                    if v.get("video_id")
                )
                count = len(items)
            elif source == "tmdb":
                items = ad["tmdb"].trailer_items(media_type, item_id)[
                    : self.valves.max_videos
                ]
                content = "".join(
                    _youtube_iframe(v.get("video_id"), v.get("name", ""))
                    for v in items
                    if v.get("video_id")
                )
                count = len(items)
            else:
                raise ValueError(f"videos not supported for source '{source}'")

            if count == 0:
                return _ok(source, {"display_markdown": "", "count": 0})
            return _ok(source, {"display_markdown": content, "count": count})

        return _call_adapter(source, run)

    # ===========================================================
    # CREDITS & SIMILAR
    # ===========================================================

    def get_media_credits(
        self,
        source: Literal["steam", "igdb", "tmdb", "hardcover"],
        item_id: str,
        media_type: Literal["movie", "tv"] = "movie",
        __user__: dict = {},
    ) -> str:
        """
        Get the people/companies behind a media item: full cast & crew for TMDB, developers/
        publishers for Steam and IGDB, authors for Hardcover. ComicVine credits are exposed
        via issue/character detail fields instead (use get_media_details). For music, artist
        credits are already included in get_music_album_details.
        :param source: provider - one of "steam", "igdb", "tmdb", "hardcover"
        :param item_id: the ID of the item on that provider
        :param media_type: needed for tmdb only ("movie" or "tv")
        :return: JSON string with credits, or {"error": ..., "error_code": ...}
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)

        def run():
            if source == "steam":
                return _ok(source, ad["steam"].credits(item_id))
            if source == "igdb":
                return _ok(source, ad["igdb"].credits(item_id))
            if source == "tmdb":
                return _ok(source, ad["tmdb"].credits(media_type, item_id))
            if source == "hardcover":
                return _ok(source, ad["hardcover"].credits(item_id))
            raise ValueError(f"credits not supported for source '{source}'")

        return _call_adapter(source, run)

    def get_similar_media(
        self,
        source: Literal["igdb", "tmdb"],
        item_id: str,
        media_type: Literal["movie", "tv"] = "movie",
        limit: int = 10,
        __user__: dict = {},
    ) -> str:
        """
        Get similar/recommended items for a given media item. Supported for TMDB
        (movie/tv recommendations) and IGDB (similar_games) only. Steam has no comparable
        API endpoint, and Hardcover/ComicVine don't expose one either. For music, use
        get_similar_artists (ListenBrainz, needs the artist MBID) instead.
        :param source: provider - one of "igdb", "tmdb"
        :param item_id: the ID of the reference item on that provider
        :param media_type: needed for tmdb only ("movie" or "tv")
        :param limit: max number of similar items to return
        :return: JSON string with similar items, or {"error": ..., "error_code": ...}
        """
        uv = self._get_uv(__user__)
        ad = self._adapters(uv)

        def run():
            if source == "igdb":
                return _ok(source, ad["igdb"].similar(item_id, limit))
            if source == "tmdb":
                return _ok(source, ad["tmdb"].similar(media_type, item_id, limit))
            raise ValueError(f"similar items not supported for source '{source}'")

        return _call_adapter(source, run)

    # ===========================================================
    # SPECIALIZED EXTRAS
    # ===========================================================

    def get_steam_owned_games(self, limit: int = 200, __user__: dict = {}) -> str:
        """
        Get the full list of games owned by the user's Steam account, with total playtime.
        Requires steam_api_key and steam_id set in UserValves.
        :param limit: max number of games to return
        :return: JSON string with the owned games library, or an error
        """
        uv = self._get_uv(__user__)
        ad = SteamAdapter(uv.steam_api_key or None, uv.steam_id or None)
        return _call_adapter("steam", lambda: _ok("steam", ad.library(limit)))

    def get_steam_recently_played(self, __user__: dict = {}) -> str:
        """
        Get games the user played in the last two weeks, with recent playtime.
        Requires steam_api_key and steam_id set in UserValves.
        :return: JSON string with recently played games, or an error
        """
        uv = self._get_uv(__user__)
        ad = SteamAdapter(uv.steam_api_key or None, uv.steam_id or None)
        return _call_adapter("steam", lambda: _ok("steam", ad.recently_played()))

    def get_steam_achievements(self, app_id: str, __user__: dict = {}) -> str:
        """
        Get the user's achievement progress (name + achieved flag) for a specific Steam game.
        Requires steam_api_key and steam_id set in UserValves.
        :param app_id: Steam application ID of the game
        :return: JSON string with achievement list, or an error
        """
        uv = self._get_uv(__user__)
        ad = SteamAdapter(uv.steam_api_key or None, uv.steam_id or None)
        return _call_adapter("steam", lambda: _ok("steam", ad.achievements(app_id)))

    def get_tmdb_season_details(
        self, tv_id: str, season_number: int, __user__: dict = {}
    ) -> str:
        """
        Get details of a specific season of a TV show, including full episode list with
        each episode's rating and still image.
        :param tv_id: TMDB ID of the TV show
        :param season_number: season number (0 = specials)
        :return: JSON string with season and episode data, or an error
        """
        uv = self._get_uv(__user__)
        ad = TMDBAdapter(uv.tmdb_api_key or None, uv.tmdb_bearer_token or None)
        return _call_adapter(
            "tmdb", lambda: _ok("tmdb", ad.season_details(tv_id, season_number))
        )

    def get_tmdb_episode_details(
        self, tv_id: str, season_number: int, episode_number: int, __user__: dict = {}
    ) -> str:
        """
        Get details of a single TV episode: full overview, air date, rating.
        :param tv_id: TMDB ID of the TV show
        :param season_number: season number
        :param episode_number: episode number within the season
        :return: JSON string with episode data, or an error
        """
        uv = self._get_uv(__user__)
        ad = TMDBAdapter(uv.tmdb_api_key or None, uv.tmdb_bearer_token or None)
        return _call_adapter(
            "tmdb",
            lambda: _ok(
                "tmdb", ad.episode_details(tv_id, season_number, episode_number)
            ),
        )

    def get_hardcover_author_books(
        self, author_name: str, limit: int = 10, __user__: dict = {}
    ) -> str:
        """
        Get books written by a given author from Hardcover.
        :param author_name: author name (partial match supported)
        :param limit: max number of books per author
        :return: JSON string with authors and their books, or an error
        """
        uv = self._get_uv(__user__)
        ad = HardcoverAdapter(uv.hardcover_api_token or None)
        return _call_adapter(
            "hardcover", lambda: _ok("hardcover", ad.author_books(author_name, limit))
        )

    def get_comicvine_volume_issues(
        self, volume_id: str, limit: int = 50, __user__: dict = {}
    ) -> str:
        """
        Get the list of issues belonging to a comic volume (series), ordered by issue number.
        :param volume_id: ComicVine volume ID
        :param limit: max number of issues to return
        :return: JSON string with the issue list, or an error
        """
        uv = self._get_uv(__user__)
        ad = ComicVineAdapter(uv.comicvine_api_key or None)
        return _call_adapter(
            "comicvine", lambda: _ok("comicvine", ad.volume_issues(volume_id, limit))
        )

    def get_igdb_upcoming_games(self, limit: int = 10, __user__: dict = {}) -> str:
        """
        Get upcoming/unreleased games from IGDB sorted by community hype.
        :param limit: max number of games to return
        :return: JSON string with upcoming games, or an error
        """
        uv = self._get_uv(__user__)
        ad = IGDBAdapter(uv.igdb_client_id or None, uv.igdb_client_secret or None)
        return _call_adapter("igdb", lambda: _ok("igdb", ad.upcoming(limit)))

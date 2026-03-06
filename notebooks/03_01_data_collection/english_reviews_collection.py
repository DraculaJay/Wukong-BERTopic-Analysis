"""
Scrape Steam reviews for a game within a time window after release, 
saving Chinese (schinese) and English (english) separately.

Data source: https://store.steampowered.com/appreviews/2358720?json=1
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, Iterable, Optional, Tuple

import requests


STEAM_REVIEWS_ENDPOINT = "https://store.steampowered.com/appreviews/{appid}?json=1"


@dataclass
class ScrapeConfig:
    appid: int
    release_utc: datetime
    window_days: int = 30
    languages: Tuple[str, ...] = ("english",)
    out_dir: str = "steam_reviews_out_en"
    # Steamworks says up to 100 max
    per_page: int = 100
    # "recent" is sorted by creation time; best for paging until empty
    filter: str = "recent"
    review_type: str = "all"
    purchase_type: str = "all"
    include_offtopic: bool = False  # set True to include review-bomb/offtopic
    # polite scraping
    min_sleep: float = 0.6
    max_sleep: float = 1.4
    timeout_sec: int = 30
    max_retries: int = 8


def dt_to_unix(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def unix_to_dt(ts: int) -> datetime:
    return datetime.fromtimestamp(ts, tz=timezone.utc)


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def session_with_headers() -> requests.Session:
    s = requests.Session()
    s.headers.update(
        {
            "User-Agent": (
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/122.0.0.0 Safari/537.36"
            ),
            "Accept": "application/json,text/plain,*/*",
            "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8,zh;q=0.7",
            "Connection": "keep-alive",
        }
    )
    return s


def request_page(
    s: requests.Session,
    cfg: ScrapeConfig,
    language: str,
    cursor: str,
) -> Dict[str, Any]:
    url = STEAM_REVIEWS_ENDPOINT.format(appid=cfg.appid)

    params = {
        "filter": cfg.filter,  # recent / updated / all
        "language": language,  # schinese / english / all
        "cursor": cursor,      # "*" first page, then use returned cursor
        "review_type": cfg.review_type,
        "purchase_type": cfg.purchase_type,
        "num_per_page": str(cfg.per_page),
    }

    if cfg.include_offtopic:
        params["filter_offtopic_activity"] = "0"
        
    params["cursor"] = cursor

    backoff = 1.0
    for attempt in range(cfg.max_retries):
        try:
            r = s.get(url, params=params, timeout=cfg.timeout_sec)
            if r.status_code == 200:
                data = r.json()
                return data
            elif r.status_code in (429, 500, 502, 503, 504):
                sleep_s = backoff + random.uniform(0, 0.5)
                time.sleep(sleep_s)
                backoff = min(backoff * 2, 60)
            else:
                raise RuntimeError(f"HTTP {r.status_code}: {r.text[:200]}")
        except (requests.RequestException, ValueError) as e:
            sleep_s = backoff + random.uniform(0, 0.5)
            time.sleep(sleep_s)
            backoff = min(backoff * 2, 60)

    raise RuntimeError("Max retries exceeded while requesting Steam reviews.")


def iter_reviews_in_window(
    cfg: ScrapeConfig,
    language: str,
    progress_path: str,
) -> Iterable[Dict[str, Any]]:
    """
    Pages backwards in time (newest -> older) using filter=recent.
    Yields only reviews within [release, release+window_days].
    Stops once we have gone earlier than release time.
    """
    s = session_with_headers()

    start_dt = cfg.release_utc
    end_dt = cfg.release_utc + timedelta(days=cfg.window_days)
    start_ts = dt_to_unix(start_dt)
    end_ts = dt_to_unix(end_dt)

    # resume support
    cursor = "*"
    seen = 0
    kept = 0
    started_keeping = False  # once we pass end_dt, we start writing

    if os.path.exists(progress_path):
        try:
            with open(progress_path, "r", encoding="utf-8") as f:
                st = json.load(f)
            same_release = st.get("release_utc") == cfg.release_utc.isoformat()
            same_window = int(st.get("window_days", -1)) == int(cfg.window_days)
            if (
                st.get("language") == language
                and int(st.get("appid", -1)) == cfg.appid
                and same_release
                and same_window
            ):
                cursor = st.get("cursor", "*")
                seen = int(st.get("seen", 0))
                kept = int(st.get("kept", 0))
                started_keeping = bool(st.get("started_keeping", False))
        except Exception:
            cursor = "*"
            seen = 0
            kept = 0
            started_keeping = False

    while True:
        data = request_page(s, cfg, language=language, cursor=cursor)
        if int(data.get("success", 0)) != 1:
            raise RuntimeError(f"Steam API success != 1, got: {data.get('success')}")

        cursor = data.get("cursor", "")
        reviews = data.get("reviews", []) or []

        if not reviews:
            break

        print(f"[{language}] fetched={len(reviews)} total_seen={seen} kept={kept}", flush=True)

        # reviews are newest->older for filter=recent
        # We use the min timestamp in page to decide stop condition
        page_min_ts = None

        for rv in reviews:
            seen += 1
            ts = int(rv.get("timestamp_created", 0))
            if page_min_ts is None or ts < page_min_ts:
                page_min_ts = ts

            # newest->older:
            if ts > end_ts:
                continue
            else:
                started_keeping = True

            if start_ts <= ts <= end_ts:
                kept += 1
                yield {
                    "appid": cfg.appid,
                    "language": rv.get("language"),
                    "recommendationid": rv.get("recommendationid"),
                    "steamid": (rv.get("author", {}) or {}).get("steamid"),
                    "timestamp_created": ts,
                    "datetime_created_utc": unix_to_dt(ts).isoformat(),
                    "timestamp_updated": int(rv.get("timestamp_updated", 0)),
                    "voted_up": bool(rv.get("voted_up", False)),
                    "votes_up": int(rv.get("votes_up", 0)),
                    "votes_funny": int(rv.get("votes_funny", 0)),
                    "weighted_vote_score": rv.get("weighted_vote_score"),
                    "comment_count": int(rv.get("comment_count", 0)),
                    "steam_purchase": bool(rv.get("steam_purchase", False)),
                    "received_for_free": bool(rv.get("received_for_free", False)),
                    "written_during_early_access": bool(rv.get("written_during_early_access", False)),
                    "review": rv.get("review", ""),
                }

        ensure_dir(os.path.dirname(progress_path) or ".")
        with open(progress_path, "w", encoding="utf-8") as f:
            json.dump(
                {
                    "appid": cfg.appid,
                    "language": language,
                    "cursor": cursor,
                    "seen": seen,
                    "kept": kept,
                    "started_keeping": started_keeping,
                    "release_utc": cfg.release_utc.isoformat(),
                    "window_days": cfg.window_days,
                    "updated_at_utc": datetime.now(timezone.utc).isoformat(),
                },
                f,
                ensure_ascii=False,
                indent=2,
            )

        if page_min_ts is not None and page_min_ts < start_ts:
            break

        if page_min_ts is not None:
            print(f"[{language}] page_oldest_utc={unix_to_dt(page_min_ts).isoformat()} cursor_head={str(cursor)[:10]}", flush=True)

        # polite sleep
        time.sleep(random.uniform(cfg.min_sleep, cfg.max_sleep))


def write_jsonl(out_path: str, rows: Iterable[Dict[str, Any]]) -> int:
    n = 0
    with open(out_path, "a", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
            n += 1
    return n


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Scrape Steam reviews (English only) in the first N days after release."
    )
    parser.add_argument("--appid", type=int, default=2358720, help="Steam AppID (default: 2358720)")
    parser.add_argument(
        "--release-utc",
        type=str,
        default="2024-08-20T01:58:28Z",
        help="Release time in UTC ISO format (default from SteamDB). Example: 2024-08-20T00:00:00Z",
    )
    parser.add_argument("--window-days", type=int, default=30, help="Days after release to keep (default: 30)")
    parser.add_argument("--out-dir", type=str, default="steam_reviews_out_en", help="Output directory")
    parser.add_argument("--per-page", type=int, default=100, help="Reviews per request (max 100)")
    parser.add_argument("--include-offtopic", action="store_true", help="Include off-topic/review-bomb reviews")
    parser.add_argument("--min-sleep", type=float, default=0.6, help="Min sleep between requests")
    parser.add_argument("--max-sleep", type=float, default=1.4, help="Max sleep between requests")
    args = parser.parse_args()

    # parse release time
    rel = args.release_utc.strip()
    if rel.endswith("Z"):
        rel = rel[:-1] + "+00:00"
    release_dt = datetime.fromisoformat(rel).astimezone(timezone.utc)

    cfg = ScrapeConfig(
        appid=args.appid,
        release_utc=release_dt,
        window_days=args.window_days,
        out_dir=args.out_dir,
        per_page=min(max(args.per_page, 1), 100),
        include_offtopic=args.include_offtopic,
        min_sleep=max(args.min_sleep, 0.0),
        max_sleep=max(args.max_sleep, max(args.min_sleep, 0.0)),
    )

    ensure_dir(cfg.out_dir)

    for lang in cfg.languages:
        out_path = os.path.join(cfg.out_dir, f"{cfg.appid}_{lang}_first{cfg.window_days}d.jsonl")
        progress_path = os.path.join(cfg.out_dir, f"{cfg.appid}_{lang}_progress.json")

        print(f"\n==> Language={lang}  Output={out_path}")
        print(f"    Release(UTC)={cfg.release_utc.isoformat()}  WindowDays={cfg.window_days}")
        print(f"    ResumeState={progress_path}")

        n_written = write_jsonl(
            out_path,
            iter_reviews_in_window(cfg, language=lang, progress_path=progress_path),
        )
        print(f"    Written this run: {n_written} rows")

    print("\nDone.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
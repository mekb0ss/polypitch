"""
Polymarket Soccer Fixture Discovery & Cloud JSON Feed Builder.

Connects directly to Polymarket's public Gamma API (no auth required),
uses league_mappings.json for friendly display names where available while
keeping ALL soccer leagues/matches, applies liquidity & spread gates, and outputs either:
  1) The legacy Excel-compatible CSV (default when run with no flags), and/or
  2) A normalized fixtures.json feed for the PolyPitch static web dashboard.
"""

from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timedelta, timezone
import json
import os
import re
import sys

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:
    import orjson as _orjson
except ImportError:
    _orjson = None

# Anchor file paths to the directory containing this script
_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

try:
    from app_paths import BASE_DIR
except ImportError:
    # Standalone / cloud runner fallback (GitHub Actions, local clone, etc.)
    BASE_DIR = _HERE

DEFAULT_CSV_FILE = os.path.join(BASE_DIR, "polymarket_soccer_games_today.csv")
DEFAULT_LEAGUE_MAP_FILE = os.path.join(BASE_DIR, "league_mappings.json")
DEFAULT_JSON_FILE = os.path.join(BASE_DIR, "data", "fixtures.json")

GAMMA_API_URL = "https://gamma-api.polymarket.com/events"

PRIMARY_TAG_SLUGS = [
    "soccer",
    "epl",
    "champions-league",
    "la-liga",
    "serie-a",
    "bundesliga",
    "mls",
]

MIN_GAME_LIQUIDITY = 5000.0  # Default cutoff for desktop EV pipeline

# Friendly display names for the 40 canonical keys in league_mappings.json
LEAGUE_DISPLAY_NAMES = {
    "soccer_uefa_champs_league": "UEFA Champions League",
    "soccer_uefa_champs_league_qualification": "UCL Qualification",
    "soccer_uefa_europa_league": "UEFA Europa League",
    "soccer_uefa_europa_conference_league": "Europa Conference League",
    "soccer_epl": "Premier League",
    "soccer_fa_cup": "FA Cup",
    "soccer_england_efl_cup": "EFL Cup",
    "soccer_spain_la_liga": "La Liga",
    "soccer_spain_segunda_division": "La Liga 2",
    "soccer_italy_serie_a": "Serie A",
    "soccer_germany_bundesliga": "Bundesliga",
    "soccer_germany_bundesliga2": "Bundesliga 2",
    "soccer_germany_dfb_pokal": "DFB-Pokal",
    "soccer_france_ligue_1": "Ligue 1",
    "soccer_france_ligue_two": "Ligue 2",
    "soccer_netherlands_eredivisie": "Eredivisie",
    "soccer_portugal_primeira_liga": "Primeira Liga",
    "soccer_greece_super_league": "Super League Greece",
    "soccer_turkey_super_league": "Süper Lig",
    "soccer_spl": "Scottish Premiership",
    "soccer_austria_bundesliga": "Austrian Bundesliga",
    "soccer_switzerland_superleague": "Swiss Super League",
    "soccer_denmark_superliga": "Danish Superliga",
    "soccer_norway_eliteserien": "Eliteserien",
    "soccer_sweden_allsvenskan": "Allsvenskan",
    "soccer_sweden_superettan": "Superettan",
    "soccer_finland_veikkausliiga": "Veikkausliiga",
    "soccer_poland_ekstraklasa": "Ekstraklasa",
    "soccer_league_of_ireland": "League of Ireland",
    "soccer_russia_premier_league": "Russian Premier League",
    "soccer_usa_mls": "MLS",
    "soccer_concacaf_leagues_cup": "Leagues Cup",
    "soccer_brazil_campeonato": "Brasileirão Série A",
    "soccer_argentina_primera_division": "Liga Profesional Argentina",
    "soccer_chile_campeonato": "Primera División Chile",
    "soccer_conmebol_copa_libertadores": "Copa Libertadores",
    "soccer_conmebol_copa_sudamericana": "Copa Sudamericana",
    "soccer_saudi_arabia_pro_league": "Saudi Pro League",
    "soccer_china_superleague": "Chinese Super League",
    "soccer_korea_kleague1": "K League 1",
}

# Generic / metadata tags that should not trigger skip or unmapped warnings
_IGNORED_TAGS = frozenset({
    "soccer",
    "football",
    "sports",
    "games",
    "hide from new",
    "live",
    "featured",
    "esports",
})

# Concurrency tuning for Gamma API pagination
_MAX_STREAM_WORKERS = 8
_PAGE_WAVE_SIZE = 4

# Pre-compiled patterns and immutable exclusion tuples for hot loops
_ROOT_TITLE_RE = re.compile(
    r" - (More Markets|Total Corners|Exact Score|First Team to Score|Halftime Result|Second Half Result|Player Props)$",
    flags=re.IGNORECASE,
)
_WILL_WIN_RE = re.compile(
    r"^will\s+(.+?)\s+win(?:\s+on\b|\s+against\b|\s+vs\.?\b|\?|$)",
    flags=re.IGNORECASE,
)
_OU_EXCLUDED_TERMS = ("1st half", "2nd half", "half", "corner", "card", "team", "player")
_ML_EXCLUDED_TERMS = (
    "half",
    "corner",
    "card",
    "score",
    "spread",
    "player",
    "penalty",
    "quarter",
)


def _create_http_session(pool_size: int = 16) -> requests.Session:
    """Builds a thread-safe keep-alive HTTP session with transient-error retries."""
    session = requests.Session()
    retry = Retry(
        total=2,
        backoff_factor=0.3,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET"]),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(
        pool_connections=pool_size,
        pool_maxsize=pool_size,
        max_retries=retry,
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _decode_response_json(resp: requests.Response):
    """Uses orjson if installed, falling back to requests' built-in JSON decoder."""
    if _orjson is not None:
        return _orjson.loads(resp.content)
    return resp.json()


def _safe_float(val, default: float | None = None) -> float | None:
    if val is None or val == "":
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def get_scan_horizon_hours() -> int:
    """Reads the active scan horizon (default 48h; cloud workflow uses 336h = 14d)."""
    try:
        return max(1, int(os.environ.get("SCAN_HORIZON_HOURS", "48")))
    except ValueError:
        return 48


def load_league_mappings(path: str = DEFAULT_LEAGUE_MAP_FILE) -> dict[str, str]:
    """Loads league_mappings.json normalized to lowercase keys."""
    if not os.path.exists(path):
        raise FileNotFoundError(f"League mapping file not found: {path}")
    with open(path, "r", encoding="utf-8") as f:
        raw = json.load(f)
    normalized: dict[str, str] = {}
    for k, v in raw.items():
        if isinstance(k, str) and isinstance(v, str):
            normalized[k.strip().lower()] = v.strip()
    return normalized


def _extract_event_tag_strings(event: dict) -> list[str]:
    """Returns deduplicated tag labels (preserving order) from a Gamma event."""
    out: list[str] = []
    seen: set[str] = set()
    for t in event.get("tags") or []:
        if isinstance(t, dict):
            for field in ("label", "slug"):
                raw_val = t.get(field)
                if raw_val:
                    s = str(raw_val).strip()
                    low = s.lower()
                    if low not in seen:
                        seen.add(low)
                        out.append(s)
        elif t:
            s = str(t).strip()
            low = s.lower()
            if low not in seen:
                seen.add(low)
                out.append(s)
    return out


def resolve_event_league(
    event: dict, league_map: dict[str, str]
) -> tuple[str | None, str, list[str]]:
    """
    Matches event tags against league_mappings.json (case-insensitive).

    Returns (canonical_key_or_none, status, raw_display_labels) where status is:
      - "active": matched a non-"skip" canonical key (longest match wins so
                  e.g. "la liga 2" beats "la liga" and "ucl qualification" beats "ucl")
      - "skip":   no active league matched, and at least one real tag mapped to "skip"
      - "unmapped": no tag matched anything in league_mappings.json
    """
    display_labels: list[str] = []
    seen_display: set[str] = set()
    active_matches: list[tuple[int, str]] = []
    has_skip = False

    for t in event.get("tags") or []:
        candidates: list[str] = []
        if isinstance(t, dict):
            label = str(t.get("label") or "").strip()
            slug = str(t.get("slug") or "").strip()
            if label and label.lower() not in seen_display:
                seen_display.add(label.lower())
                display_labels.append(label)
            if label:
                candidates.append(label.lower())
            if slug:
                candidates.append(slug.lower())
                candidates.append(slug.lower().replace("-", " "))
        elif t:
            s = str(t).strip()
            if s and s.lower() not in seen_display:
                seen_display.add(s.lower())
                display_labels.append(s)
            candidates.append(s.lower())

        for cand in candidates:
            if not cand or cand in _IGNORED_TAGS:
                continue
            mapped = league_map.get(cand)
            if not mapped:
                continue
            if mapped.lower() == "skip":
                has_skip = True
            else:
                active_matches.append((len(cand), mapped))

    if active_matches:
        # Prefer the most specific (longest) matching tag name
        active_matches.sort(key=lambda item: item[0], reverse=True)
        return active_matches[0][1], "active", display_labels

    if has_skip:
        return None, "skip", display_labels

    return None, "unmapped", display_labels


def parse_json_field(val):
    """Safely parse stringified JSON arrays returned by Gamma API."""
    if isinstance(val, str):
        try:
            return _orjson.loads(val) if _orjson is not None else json.loads(val)
        except Exception:
            return val
    return val if val is not None else []


def clean_root_title(title) -> str:
    """Normalize event titles to group main markets with sub-markets (e.g. '- More Markets')."""
    return _ROOT_TITLE_RE.sub("", str(title).strip())


_SHORT_TZ_RE = re.compile(r"([+-]\d{2})$")


def parse_event_kickoff_utc(event: dict) -> datetime | None:
    """Parses event gameStartTime/endDate as a timezone-aware UTC datetime."""
    match_time_str = event.get("gameStartTime") or event.get("endDate")
    if not match_time_str:
        return None
    try:
        clean = str(match_time_str).strip().replace(" ", "T")
        if clean.endswith("Z"):
            clean = clean[:-1] + "+00:00"
        elif _SHORT_TZ_RE.search(clean):
            clean = _SHORT_TZ_RE.sub(r"\1:00", clean)
        dt = datetime.fromisoformat(clean)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def get_event_hours_to_ko(event: dict, now_utc: datetime | None = None) -> float | None:
    """Computes hours from now (UTC) until event start/end time."""
    ko_utc = parse_event_kickoff_utc(event)
    if ko_utc is None:
        return None
    ref_now = now_utc if now_utc is not None else datetime.now(timezone.utc)
    return (ko_utc - ref_now).total_seconds() / 3600.0


def is_target_market(question: str, line_label: str) -> tuple[bool, str | None]:
    """
    Filters strictly for:
      1. Moneyline / Match Result (1X2)
      2. Total Match Goals Over/Under 2.5
    """
    q = str(question).strip()
    label = str(line_label).strip()
    q_lower = q.lower()

    if label == "O/U 2.5" or q.endswith(": O/U 2.5"):
        if not any(x in q_lower for x in _OU_EXCLUDED_TERMS):
            return True, "Over/Under 2.5 Goals"

    if q_lower.startswith("will ") and (" win" in q_lower or "end in a draw" in q_lower):
        if not any(x in q_lower for x in _ML_EXCLUDED_TERMS):
            return True, "Moneyline"

    return False, None


def passes_gamma_liquidity_gate(
    market: dict,
    hours_to_ko: float | None,
    horizon_hours: int,
    min_liq_24h: float = 200.0,
    min_liq_later: float = 1000.0,
    max_spread: float = 0.06,
) -> tuple[bool, str]:
    """
    Filters out stub/mirage orderbooks. Defaults match the strict EV scanner;
    cloud UI mode loosens these via CLI/env so next-week fixtures still appear.
    """
    if hours_to_ko is not None:
        if hours_to_ko > float(horizon_hours):
            return False, f"beyond_{horizon_hours}h"
        if hours_to_ko < -2.0:
            return False, "already_started"

    liq = _safe_float(market.get("liquidityNum") or market.get("liquidity"), 0.0) or 0.0
    min_liq = min_liq_24h if (hours_to_ko is None or hours_to_ko <= 24.0) else min_liq_later
    if liq < min_liq:
        return False, f"low_liq_${liq:.0f}<${min_liq:.0f}"

    best_bid = _safe_float(market.get("bestBid"), 0.0) or 0.0
    best_ask = _safe_float(market.get("bestAsk"), 0.0) or 0.0
    if best_bid > 0.0 and best_ask > 0.0 and (best_ask - best_bid) > (max_spread + 1e-9):
        return False, f"wide_spread_{(best_ask - best_bid) * 100:.1f}c"

    return True, "ok"


def _fetch_single_page(
    session: requests.Session, extra_params: dict, limit: int, offset: int
) -> tuple[list, bool]:
    """Fetches a single paginated Gamma API slice. Returns (batch, should_stop)."""
    params = {
        "active": "true",
        "closed": "false",
        "limit": limit,
        "offset": offset,
        "order": "volume24hr",
        "ascending": "false",
    }
    params.update(extra_params)

    try:
        resp = session.get(GAMMA_API_URL, params=params, timeout=20)
        if resp.status_code == 422:
            return [], True
        resp.raise_for_status()
        batch = _decode_response_json(resp)
    except requests.RequestException as e:
        print(f"Warning: API request failed with params {params}: {e}")
        return [], True

    if not batch or not isinstance(batch, list):
        return [], True

    return batch, len(batch) < limit


def fetch_events_by_params(
    extra_params: dict,
    session: requests.Session | None = None,
    max_offset: int = 2000,
) -> list:
    """Query Gamma API with given parameters using keep-alive pooling and wave pagination."""
    owns_session = session is None
    if owns_session:
        session = _create_http_session(pool_size=_PAGE_WAVE_SIZE + 2)

    limit = 100
    try:
        first_batch, should_stop = _fetch_single_page(session, extra_params, limit, 0)
        if should_stop:
            return first_batch

        events = list(first_batch)
        next_offset = limit

        with ThreadPoolExecutor(max_workers=_PAGE_WAVE_SIZE) as page_pool:
            while next_offset <= max_offset:
                wave_offsets = [
                    off
                    for off in range(
                        next_offset,
                        min(max_offset + 1, next_offset + limit * _PAGE_WAVE_SIZE),
                        limit,
                    )
                ]
                if not wave_offsets:
                    break

                futures = [
                    page_pool.submit(_fetch_single_page, session, extra_params, limit, off)
                    for off in wave_offsets
                ]

                reached_end = False
                for fut in futures:
                    batch, stop = fut.result()
                    if batch:
                        events.extend(batch)
                    if stop:
                        reached_end = True
                        break

                if reached_end:
                    break

                next_offset += limit * _PAGE_WAVE_SIZE

        return events
    finally:
        if owns_session:
            session.close()


def _extract_yes_prob_and_label(market: dict, outcomes, outcome_prices) -> tuple[str, float | None, bool]:
    """
    Normalizes a 1X2 binary leg ('Will Arsenal win...?') to ('Arsenal', 0.54, True)
    or a draw market ('Will X vs Y end in a draw?') to ('Draw', 0.25, False).
    """
    question = str(market.get("question") or "").strip()
    line_label = str(market.get("groupItemTitle") or "").strip()
    q_low = question.lower()
    is_draw = "end in a draw" in q_low or line_label.lower().startswith("draw")

    prob: float | None = None
    if isinstance(outcomes, list) and isinstance(outcome_prices, list):
        yes_idx = None
        for idx, out in enumerate(outcomes):
            if str(out).strip().lower() == "yes":
                yes_idx = idx
                break
        if yes_idx is None and len(outcome_prices) > 0:
            yes_idx = 0
        if yes_idx is not None and yes_idx < len(outcome_prices):
            prob = _safe_float(outcome_prices[yes_idx])

    if prob is None:
        prob = _safe_float(market.get("lastTradePrice"))

    if is_draw:
        return "Draw", prob, True

    if line_label and line_label.lower() not in ("yes", "no"):
        return line_label, prob, False

    m = _WILL_WIN_RE.match(question)
    if m:
        return m.group(1).strip(), prob, False

    return question, prob, False


def _order_moneyline_legs(legs: list[dict], match_title: str) -> list[dict]:
    """Orders 1X2 legs as Home, Draw, Away based on match title '<Home> vs. <Away>'."""
    draw_legs = [l for l in legs if l.get("is_draw")]
    team_legs = [l for l in legs if not l.get("is_draw")]

    title_parts = re.split(r"\s+vs\.?\s+", match_title, maxsplit=1, flags=re.IGNORECASE)
    home_hint = title_parts[0].strip().lower() if len(title_parts) == 2 else ""
    away_hint = title_parts[1].strip().lower() if len(title_parts) == 2 else ""

    if len(team_legs) == 2 and home_hint and away_hint:
        lbl0 = team_legs[0]["label"].lower()
        lbl1 = team_legs[1]["label"].lower()
        score0_home = (lbl0 in home_hint or home_hint in lbl0)
        score1_home = (lbl1 in home_hint or home_hint in lbl1)
        if score1_home and not score0_home:
            team_legs = [team_legs[1], team_legs[0]]

    if len(team_legs) == 2 and len(draw_legs) == 1:
        return [
            {**team_legs[0], "role": "home"},
            {**draw_legs[0], "role": "draw"},
            {**team_legs[1], "role": "away"},
        ]

    ordered = []
    for l in team_legs:
        ordered.append({**l, "role": "team"})
    for l in draw_legs:
        ordered.append({**l, "role": "draw"})
    return ordered


def _build_ou_object(market: dict, outcomes, outcome_prices, base_entry: dict) -> dict:
    """Extracts Over / Under 2.5 implied probabilities cleanly."""
    over_prob = None
    under_prob = None
    if isinstance(outcomes, list) and isinstance(outcome_prices, list):
        for out, pr in zip(outcomes, outcome_prices):
            name = str(out).strip().lower()
            p = _safe_float(pr)
            if name in ("over", "yes"):
                over_prob = p
            elif name in ("under", "no"):
                under_prob = p
    return {
        **base_entry,
        "over_prob": round(over_prob, 4) if over_prob is not None else None,
        "under_prob": round(under_prob, 4) if under_prob is not None else None,
    }


def fetch_and_process_soccer_games(
    horizon_hours: int | None = None,
    min_game_liquidity: float | None = None,
    min_liq_24h: float | None = None,
    min_liq_later: float | None = None,
    max_spread: float | None = None,
    league_map_path: str = DEFAULT_LEAGUE_MAP_FILE,
    include_unmapped: bool = False,
    max_offset: int | None = None,
) -> tuple[list[dict], dict]:
    """
    Retrieves soccer fixtures from Polymarket Gamma API, keeps ALL leagues/matches
    (using league_mappings.json only for friendly display names), and returns
    (legacy_csv_rows, normalized_feed_payload).
    """
    horizon_hours = horizon_hours if horizon_hours is not None else get_scan_horizon_hours()
    min_game_liquidity = (
        min_game_liquidity
        if min_game_liquidity is not None
        else (_safe_float(os.environ.get("MIN_GAME_LIQUIDITY"), MIN_GAME_LIQUIDITY) or MIN_GAME_LIQUIDITY)
    )
    min_liq_24h = (
        min_liq_24h
        if min_liq_24h is not None
        else (_safe_float(os.environ.get("MIN_MARKET_LIQ_24H"), 200.0) or 200.0)
    )
    min_liq_later = (
        min_liq_later
        if min_liq_later is not None
        else (_safe_float(os.environ.get("MIN_MARKET_LIQ_LATER"), 1000.0) or 1000.0)
    )
    max_spread = (
        max_spread
        if max_spread is not None
        else (_safe_float(os.environ.get("MAX_SPREAD"), 0.06) or 0.06)
    )
    max_offset = max_offset if max_offset is not None else int(os.environ.get("GAMMA_MAX_OFFSET", "2000"))

    league_map = load_league_mappings(league_map_path)
    horizon_float = float(horizon_hours)
    now_utc = datetime.now(timezone.utc)
    window_end_utc = now_utc + timedelta(hours=horizon_hours)

    print(
        f"Time Window ({horizon_hours}h Horizon, UTC): "
        f"{now_utc.strftime('%Y-%m-%d %H:%M UTC')} to {window_end_utc.strftime('%Y-%m-%d %H:%M UTC')}"
    )
    print(f"Loaded {len(league_map)} league mapping entries from '{league_map_path}'.")
    print("Fetching active soccer games from Polymarket Gamma API...")

    seen_event_ids: set[str] = set()
    raw_events: list[dict] = []
    event_hours_cache: dict[str, float] = {}
    event_ko_cache: dict[str, datetime] = {}

    session = _create_http_session(pool_size=_MAX_STREAM_WORKERS * _PAGE_WAVE_SIZE + 4)
    try:
        query_specs = [{"tag_slug": tag} for tag in PRIMARY_TAG_SLUGS] + [{}]
        with ThreadPoolExecutor(max_workers=_MAX_STREAM_WORKERS) as stream_pool:
            futures = [
                stream_pool.submit(fetch_events_by_params, params, session, max_offset)
                for params in query_specs
            ]
            stream_results = [fut.result() for fut in futures]
    finally:
        session.close()

    tagged_results = stream_results[:-1]
    general_events = stream_results[-1]

    for tagged_events in tagged_results:
        for event in tagged_events:
            event_id = event.get("id")
            if event_id and event_id not in seen_event_ids:
                ko_utc = parse_event_kickoff_utc(event)
                if ko_utc is not None:
                    hours_to_ko = (ko_utc - now_utc).total_seconds() / 3600.0
                    if -2.0 <= hours_to_ko <= horizon_float:
                        seen_event_ids.add(event_id)
                        event_hours_cache[event_id] = hours_to_ko
                        event_ko_cache[event_id] = ko_utc
                        raw_events.append(event)

    for event in general_events:
        event_id = event.get("id")
        if event_id and event_id not in seen_event_ids:
            slug = str(event.get("slug") or "").lower()
            title = str(event.get("title") or "").lower()
            if "soccer" in slug or "soccer" in title:
                ko_utc = parse_event_kickoff_utc(event)
                if ko_utc is not None:
                    hours_to_ko = (ko_utc - now_utc).total_seconds() / 3600.0
                    if -2.0 <= hours_to_ko <= horizon_float:
                        seen_event_ids.add(event_id)
                        event_hours_cache[event_id] = hours_to_ko
                        event_ko_cache[event_id] = ko_utc
                        raw_events.append(event)

    print(f"Found {len(raw_events)} total raw soccer event groups in the {horizon_hours}h window.")

    # Group related events (e.g. main event + "- More Markets")
    match_groups: dict[str, list[dict]] = {}
    for event in raw_events:
        root_title = clean_root_title(event.get("title", ""))
        match_groups.setdefault(root_title, []).append(event)

    filtered_rows: list[dict] = []
    fixtures: list[dict] = []
    kept_matches_count = 0
    skipped_stub_lines = 0
    skipped_low_game_liq = 0
    skipped_by_league_json = 0
    skipped_unmapped = 0
    unmapped_tag_counter: Counter[str] = Counter()

    for root_title, events in match_groups.items():
        # Resolve canonical league across the grouped events
        league_key: str | None = None
        group_status = "unmapped"
        combined_raw_tags: list[str] = []
        seen_raw_tags: set[str] = set()

        for ev in events:
            ev_key, ev_status, ev_labels = resolve_event_league(ev, league_map)
            for lbl in ev_labels:
                if lbl.lower() not in seen_raw_tags:
                    seen_raw_tags.add(lbl.lower())
                    combined_raw_tags.append(lbl)
            if ev_status == "active" and league_key is None:
                league_key = ev_key
                group_status = "active"
            elif ev_status == "skip" and group_status != "active":
                group_status = "skip"

        raw_league_label = next(
            (lbl for lbl in combined_raw_tags if lbl.lower() not in _IGNORED_TAGS),
            "Other Soccer",
        )
        if group_status != "active" or league_key is None:
            league_key = "raw_" + (re.sub(r"[^a-z0-9]+", "_", raw_league_label.lower()).strip("_") or "other_soccer")
            league_display_label = raw_league_label
        else:
            league_display_label = LEAGUE_DISPLAY_NAMES.get(
                league_key, league_key.replace("soccer_", "").replace("_", " ").title()
            )

        # Entire game liquidity across all grouped markets
        total_game_liquidity = 0.0
        for ev in events:
            for m in ev.get("markets", []):
                total_game_liquidity += _safe_float(m.get("liquidityNum") or m.get("liquidity"), 0.0) or 0.0

        if total_game_liquidity < min_game_liquidity:
            skipped_low_game_liq += 1
            continue

        match_has_valid_lines = False
        ml_legs: list[dict] = []
        ou_2_5_obj: dict | None = None
        primary_event_url = ""
        primary_event_slug = ""
        primary_ko_utc: datetime | None = None
        total_volume_24h = 0.0

        for ev in events:
            event_slug = ev.get("slug") or ""
            event_url = f"https://polymarket.com/event/{event_slug}" if event_slug else ""
            if event_url and not primary_event_url:
                primary_event_url = event_url
                primary_event_slug = event_slug

            ev_id = ev.get("id")
            ko_utc = event_ko_cache.get(ev_id) if ev_id in event_ko_cache else parse_event_kickoff_utc(ev)
            if ko_utc is not None and (primary_ko_utc is None or ko_utc < primary_ko_utc):
                primary_ko_utc = ko_utc

            match_date = ev.get("gameStartTime") or ev.get("endDate")
            hours_to_ko = (
                event_hours_cache[ev_id]
                if ev_id in event_hours_cache
                else get_event_hours_to_ko(ev, now_utc=now_utc)
            )
            tag_str = ", ".join(combined_raw_tags)

            for market in ev.get("markets", []):
                question = market.get("question", "")
                line_label = market.get("groupItemTitle", "")

                is_target, market_type = is_target_market(question, line_label)
                if not is_target:
                    continue

                gate_ok, _ = passes_gamma_liquidity_gate(
                    market,
                    hours_to_ko,
                    horizon_hours,
                    min_liq_24h=min_liq_24h,
                    min_liq_later=min_liq_later,
                    max_spread=max_spread,
                )
                if not gate_ok:
                    skipped_stub_lines += 1
                    continue

                match_has_valid_lines = True
                market_id = str(market.get("id") or "")
                condition_id = str(market.get("conditionId") or "")
                outcomes = parse_json_field(market.get("outcomes", []))
                outcome_prices = parse_json_field(market.get("outcomePrices", []))
                clob_token_ids = parse_json_field(market.get("clobTokenIds", []))

                best_bid = _safe_float(market.get("bestBid"))
                best_ask = _safe_float(market.get("bestAsk"))
                last_price = _safe_float(market.get("lastTradePrice"))
                mkt_liq = _safe_float(market.get("liquidityNum") or market.get("liquidity"), 0.0) or 0.0
                vol_24h = _safe_float(market.get("volume24hr") or market.get("volume"), 0.0) or 0.0
                total_volume_24h += vol_24h
                spread_cents = (
                    round((best_ask - best_bid) * 100.0, 2)
                    if (best_bid is not None and best_ask is not None and best_bid > 0 and best_ask >= best_bid)
                    else None
                )

                base_entry = {
                    "question": question,
                    "market_id": market_id,
                    "condition_id": condition_id,
                    "clob_token_ids": clob_token_ids if isinstance(clob_token_ids, list) else [],
                    "best_bid": round(best_bid, 4) if best_bid is not None else None,
                    "best_ask": round(best_ask, 4) if best_ask is not None else None,
                    "spread_cents": spread_cents,
                    "last_price": round(last_price, 4) if last_price is not None else None,
                    "liquidity": round(mkt_liq, 2),
                    "volume_24h": round(vol_24h, 2),
                    "event_url": event_url,
                }

                if market_type == "Moneyline":
                    leg_label, yes_prob, is_draw = _extract_yes_prob_and_label(market, outcomes, outcome_prices)
                    ml_legs.append({
                        **base_entry,
                        "label": leg_label,
                        "prob": round(yes_prob, 4) if yes_prob is not None else None,
                        "is_draw": is_draw,
                    })
                elif market_type == "Over/Under 2.5 Goals":
                    ou_2_5_obj = _build_ou_object(market, outcomes, outcome_prices, base_entry)

                # Legacy CSV row
                outcomes_summary_list = []
                if isinstance(outcomes, list) and isinstance(outcome_prices, list):
                    for out, price in zip(outcomes, outcome_prices):
                        p_val = _safe_float(price)
                        pct = f"{p_val * 100:.1f}%" if p_val is not None else str(price)
                        outcomes_summary_list.append(f"{out}: {pct}")

                filtered_rows.append({
                    "Match Title": root_title,
                    "Market Type": market_type,
                    "Total Game Liquidity ($)": round(total_game_liquidity, 2),
                    "Selection / Line": line_label,
                    "Market Question": question,
                    "Outcomes & Odds (Implied %)": " | ".join(outcomes_summary_list),
                    "Best Bid": market.get("bestBid"),
                    "Best Ask": market.get("bestAsk"),
                    "Last Price": market.get("lastTradePrice"),
                    "24h Market Volume ($)": market.get("volume"),
                    "Market Liquidity ($)": market.get("liquidity"),
                    "Condition ID": condition_id,
                    "Market ID": market_id,
                    "Outcomes Raw": json.dumps(outcomes),
                    "Outcome Prices Raw": json.dumps(outcome_prices),
                    "CLOB Token IDs": json.dumps(clob_token_ids),
                    "Match End Date": match_date,
                    "Event URL": event_url,
                    "League Tags": tag_str,
                })

        if match_has_valid_lines and primary_ko_utc is not None:
            kept_matches_count += 1
            ordered_ml = _order_moneyline_legs(ml_legs, root_title)
            spreads = [l["spread_cents"] for l in ordered_ml if l.get("spread_cents") is not None]
            if ou_2_5_obj and ou_2_5_obj.get("spread_cents") is not None:
                spreads.append(ou_2_5_obj["spread_cents"])
            worst_spread = max(spreads) if spreads else None
            avg_spread = round(sum(spreads) / len(spreads), 2) if spreads else None

            fixtures.append({
                "id": primary_event_slug or re.sub(r"[^a-z0-9]+", "-", root_title.lower()).strip("-"),
                "title": root_title,
                "league_key": league_key,
                "league_label": league_display_label,
                "kickoff_utc": primary_ko_utc.isoformat().replace("+00:00", "Z"),
                "total_liquidity": round(total_game_liquidity, 2),
                "total_volume_24h": round(total_volume_24h, 2),
                "avg_spread_cents": avg_spread,
                "max_spread_cents": worst_spread,
                "event_url": primary_event_url,
                "raw_tags": combined_raw_tags,
                "moneyline": ordered_ml,
                "ou_2_5": ou_2_5_obj,
            })

    fixtures.sort(key=lambda x: (x["kickoff_utc"], -x["total_liquidity"]))

    active_league_counts: Counter[str] = Counter(fx["league_key"] for fx in fixtures)
    league_labels_by_key = {fx["league_key"]: fx["league_label"] for fx in fixtures}
    active_leagues_summary = sorted(
        [
            {
                "key": k,
                "label": league_labels_by_key.get(
                    k, LEAGUE_DISPLAY_NAMES.get(k, k.replace("soccer_", "").replace("_", " ").title())
                ),
                "count": c,
            }
            for k, c in active_league_counts.items()
        ],
        key=lambda x: (-x["count"], x["label"]),
    )

    payload = {
        "meta": {
            "generated_at_utc": now_utc.isoformat().replace("+00:00", "Z"),
            "horizon_hours": horizon_hours,
            "min_game_liquidity": min_game_liquidity,
            "max_spread": max_spread,
            "total_matches": kept_matches_count,
            "total_markets": len(filtered_rows),
            "skipped_by_league_json": skipped_by_league_json,
            "skipped_unmapped": skipped_unmapped,
            "skipped_low_game_liquidity": skipped_low_game_liq,
            "skipped_stub_lines": skipped_stub_lines,
            "active_leagues": active_leagues_summary,
            "unmapped_tag_samples": [
                {"tag": t, "count": c} for t, c in unmapped_tag_counter.most_common(20)
            ],
        },
        "fixtures": fixtures,
    }

    print(
        f"League filter: kept {kept_matches_count} matches | "
        f"skipped {skipped_by_league_json} via 'skip' tags | "
        f"skipped {skipped_unmapped} unmapped | "
        f"skipped {skipped_low_game_liq} below ${min_game_liquidity:,.0f} | "
        f"filtered {skipped_stub_lines} thin/wide-spread lines."
    )
    print(f"Extracted {len(filtered_rows)} Moneyline and O/U 2.5 market lines.")
    if unmapped_tag_counter:
        top_unmapped = ", ".join(f"{t} ({c})" for t, c in unmapped_tag_counter.most_common(6))
        print(f"Top unmapped tags (add to league_mappings.json if wanted): {top_unmapped}")

    return filtered_rows, payload


def export_to_csv(rows: list[dict], filename: str = DEFAULT_CSV_FILE, delimiter: str = ",") -> None:
    """Export filtered rows to CSV with BOM encoding for Excel compatibility."""
    if not rows:
        print("No market rows to export.")
        return

    fieldnames = [
        "Match Title",
        "Market Type",
        "Total Game Liquidity ($)",
        "Selection / Line",
        "Market Question",
        "Outcomes & Odds (Implied %)",
        "Best Bid",
        "Best Ask",
        "Last Price",
        "24h Market Volume ($)",
        "Market Liquidity ($)",
        "Condition ID",
        "Market ID",
        "Outcomes Raw",
        "Outcome Prices Raw",
        "CLOB Token IDs",
        "Match End Date",
        "Event URL",
        "League Tags",
    ]

    os.makedirs(os.path.dirname(os.path.abspath(filename)), exist_ok=True)
    with open(filename, mode="w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter=delimiter)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Successfully saved {len(rows)} lines to '{filename}'.")


def export_to_json(payload: dict, filename: str = DEFAULT_JSON_FILE) -> None:
    """Atomically writes normalized JSON feed for the static web UI."""
    abs_path = os.path.abspath(filename)
    os.makedirs(os.path.dirname(abs_path), exist_ok=True)
    tmp_path = abs_path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, abs_path)
    print(f"Successfully saved {payload['meta']['total_matches']} fixtures to '{filename}'.")


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Discover upcoming Polymarket soccer games.")
    parser.add_argument("--horizon-hours", type=int, default=None, help="Scan window ahead in hours (default 48, cloud UI uses 336).")
    parser.add_argument("--min-game-liquidity", type=float, default=None, help="Min total game liquidity in USD.")
    parser.add_argument("--min-market-liq-24h", type=float, default=None, help="Min market liquidity for <24h games.")
    parser.add_argument("--min-market-liq-later", type=float, default=None, help="Min market liquidity for >24h games.")
    parser.add_argument("--max-spread", type=float, default=None, help="Max bid-ask spread in dollars (e.g. 0.06 = 6c).")
    parser.add_argument("--league-map", type=str, default=DEFAULT_LEAGUE_MAP_FILE, help="Path to league_mappings.json.")
    parser.add_argument("--include-unmapped", action="store_true", help="Include soccer games not listed in league_mappings.json.")
    parser.add_argument("--json", type=str, default=None, dest="json_out", help="Output path for normalized fixtures.json.")
    parser.add_argument("--csv", type=str, default=DEFAULT_CSV_FILE, dest="csv_out", help="Output path for Excel CSV.")
    parser.add_argument("--no-csv", action="store_true", help="Skip writing CSV file.")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    rows, payload = fetch_and_process_soccer_games(
        horizon_hours=args.horizon_hours,
        min_game_liquidity=args.min_game_liquidity,
        min_liq_24h=args.min_market_liq_24h,
        min_liq_later=args.min_market_liq_later,
        max_spread=args.max_spread,
        league_map_path=args.league_map,
        include_unmapped=args.include_unmapped,
    )

    if args.json_out:
        # Preserve previous non-empty feed if Polymarket briefly returns 0 games during maintenance
        if payload["meta"]["total_matches"] == 0 and os.path.exists(args.json_out):
            try:
                with open(args.json_out, "r", encoding="utf-8") as prev_f:
                    prev = json.load(prev_f)
                if prev.get("fixtures"):
                    print("Warning: 0 games returned; keeping existing fixtures.json to avoid wiping the UI.")
                else:
                    export_to_json(payload, filename=args.json_out)
            except Exception:
                export_to_json(payload, filename=args.json_out)
        else:
            export_to_json(payload, filename=args.json_out)

    if not args.no_csv:
        if rows:
            export_to_csv(rows, filename=args.csv_out, delimiter=",")
        else:
            print("No qualifying soccer markets found in the time window.")

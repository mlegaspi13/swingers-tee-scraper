#!/usr/bin/env python3
"""
The Swingers Golf Club - 24/7 Live SoCal Tee-Time Aggregator
Scrapes 50+ golf courses within ~35 miles of Pico Rivera across Kenna/TeeItUp,
foreUP, Chronogolf, Quick18, and Playwright network/DOM interception, then pushes
normalized tee times to https://theswingersgolf.com/api/public/ingest-tee-times.
"""

import argparse
import asyncio
import concurrent.futures
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlencode, urlparse

try:
    import requests
except ImportError:
    requests = None  # type: ignore

try:
    from bs4 import BeautifulSoup
except ImportError:
    BeautifulSoup = None  # type: ignore

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

try:
    from zoneinfo import ZoneInfo
    PST = ZoneInfo("America/Los_Angeles")
except Exception:
    PST = timezone(timedelta(hours=-8))

DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

DEFAULT_HEADERS = {
    "User-Agent": DEFAULT_UA,
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
}

KENNA_BASE = "https://phx-api-be-east-1b.kenna.io"
FOREUP_TIMES_URL = "https://foreupsoftware.com/index.php/api/booking/times"
BATCH_SIZE = 2000

# Shared in-memory caches across dates during a single run
_KENNA_FACILITY_CACHE: Dict[str, List[Dict[str, Any]]] = {}
_FOREUP_DISCOVERY_CACHE: Dict[str, Optional[Tuple[str, str, str]]] = {}

# Known shared American Golf / LA County Kenna portals to check if a direct alias 404s
SHARED_KENNA_PORTALS = [
    "american-golf-los-angeles",
    "los-angeles-county-golf",
    "american-golf-orange-county",
    "american-golf-long-beach-public",
]


def format_time_fields(dt_or_hm: str) -> Optional[Tuple[str, str]]:
    """
    Normalizes a time string ('07:12', '7:12 AM', '2026-12-18 07:12', or ISO)
    into ('HH:MM', 'h:MM AM/PM'). Returns None if outside 05:00 - 19:30.
    """
    raw = (dt_or_hm or "").strip()
    if not raw:
        return None

    # 1. Check 12-hour format like '7:12 AM' or '07:12pm'
    m12 = re.search(r"\b(1[0-2]|0?[1-9]):([0-5][0-9])\s*([AaPp][Mm])\b", raw)
    if m12:
        hr = int(m12.group(1))
        mn = int(m12.group(2))
        ampm = m12.group(3).upper()
        if ampm == "PM" and hr != 12:
            hr += 12
        elif ampm == "AM" and hr == 12:
            hr = 0
        if not (5 <= hr <= 19):
            return None
        hhmm = f"{hr:02d}:{mn:02d}"
        disp_hr = 12 if (hr % 12 == 0) else (hr % 12)
        disp = f"{disp_hr}:{mn:02d} {'PM' if hr >= 12 else 'AM'}"
        return hhmm, disp

    # 2. Check ISO timestamp with timezone / Z
    if "T" in raw:
        try:
            iso_clean = raw.replace("Z", "+00:00")
            dt = datetime.fromisoformat(iso_clean)
            if dt.tzinfo is not None:
                dt = dt.astimezone(PST)
            if not (5 <= dt.hour <= 19):
                return None
            hhmm = dt.strftime("%H:%M")
            disp_hr = 12 if (dt.hour % 12 == 0) else (dt.hour % 12)
            disp = f"{disp_hr}:{dt.minute:02d} {'PM' if dt.hour >= 12 else 'AM'}"
            return hhmm, disp
        except Exception:
            pass

    # 3. Check 24-hour 'YYYY-MM-DD HH:MM' or 'HH:MM'
    m24 = re.search(r"(?:\s|^)([01]?[0-9]|2[0-3]):([0-5][0-9])(?::[0-5][0-9])?(?:\s|$)", raw)
    if m24:
        hr = int(m24.group(1))
        mn = int(m24.group(2))
        if not (5 <= hr <= 19):
            return None
        hhmm = f"{hr:02d}:{mn:02d}"
        disp_hr = 12 if (hr % 12 == 0) else (hr % 12)
        disp = f"{disp_hr}:{mn:02d} {'PM' if hr >= 12 else 'AM'}"
        return hhmm, disp

    return None


def normalize_price(val: Any, cents_threshold: float = 450.0) -> float:
    """Converts raw price numbers/strings into a clean USD float."""
    if val is None:
        return 0.0
    if isinstance(val, str):
        cleaned = re.sub(r"[^0-9.]", "", val)
        if not cleaned:
            return 0.0
        try:
            num = float(cleaned)
        except ValueError:
            return 0.0
    elif isinstance(val, (int, float)):
        num = float(val)
    else:
        return 0.0

    # Kenna v2 sometimes returns cents (e.g., 6200 -> $62.00)
    if num > cents_threshold:
        num = round(num / 100.0, 2)
    return round(max(0.0, num), 2)


def make_slot(
    course: Dict[str, Any],
    tee_date: str,
    hhmm: str,
    display_time: str,
    price: float,
    spots: int,
    holes: int,
    engine_label: str,
    direct_url: Optional[str] = None,
) -> Dict[str, Any]:
    spots_clamped = max(1, min(4, int(spots)))
    holes_clean = 9 if int(holes) == 9 else 18
    raw_cid = course.get("course_id", 1)
    try:
        cid_int = int(raw_cid)
    except (ValueError, TypeError):
        cid_int = int(course.get("_fallback_id", 1))
    return {
        "course_id": cid_int,
        "course_name": str(course["course_name"]),
        "miles_from_pico": float(course.get("miles_from_pico", 0.0)),
        "tee_date": tee_date,
        "tee_time": hhmm,
        "display_time": display_time,
        "price": round(float(price), 2),
        "available_spots": spots_clamped,
        "holes": holes_clean,
        "booking_engine": engine_label,
        "direct_booking_url": direct_url or course.get("booking_url", ""),
    }


def _name_match_score(course_name: str, candidate_name: str) -> int:
    stop = {"golf", "course", "club", "country", "the", "at", "and", "park", "municipal", "public"}
    c_tokens = {
        t for t in re.findall(r"[a-z0-9]+", course_name.lower())
        if len(t) > 1 and t not in stop
    }
    f_tokens = set(re.findall(r"[a-z0-9]+", (candidate_name or "").lower()))
    if not c_tokens:
        return 1 if candidate_name else 0
    return len(c_tokens & f_tokens)


# ---------------------------------------------------------------------------
# 1. KENNA / TEEITUP ADAPTER
# ---------------------------------------------------------------------------

def _get_kenna_facilities(session: requests.Session, alias: str) -> List[Dict[str, Any]]:
    if alias in _KENNA_FACILITY_CACHE:
        return _KENNA_FACILITY_CACHE[alias]
    headers = {
        **DEFAULT_HEADERS,
        "Origin": f"https://{alias}.book.teeitup.com",
        "Referer": f"https://{alias}.book.teeitup.com/",
        "x-be-alias": alias,
    }
    try:
        resp = session.get(f"{KENNA_BASE}/facilities", headers=headers, timeout=10)
        if resp.status_code == 200:
            data = resp.json()
            if isinstance(data, list):
                _KENNA_FACILITY_CACHE[alias] = data
                return data
    except Exception:
        pass
    _KENNA_FACILITY_CACHE[alias] = []
    return []


def resolve_kenna_target(session: requests.Session, course: Dict[str, Any]) -> Optional[Tuple[str, int]]:
    alias = course.get("alias", "").strip()
    fac_id = course.get("facility_id")

    # Also inspect booking_url if it is a .book.teeitup.com link with ?course=ID
    b_url = course.get("booking_url", "")
    m_host = re.search(r"https?://([a-z0-9-]+)\.book\.teeitup\.com", b_url, re.I)
    if m_host and not alias:
        alias = m_host.group(1).lower()
    if not fac_id and "course=" in b_url:
        qs = parse_qs(urlparse(b_url).query)
        if "course" in qs and qs["course"][0].isdigit():
            fac_id = int(qs["course"][0])

    candidates = [alias] if alias else []
    for shared in SHARED_KENNA_PORTALS:
        if shared not in candidates:
            candidates.append(shared)

    for cand_alias in candidates:
        facilities = _get_kenna_facilities(session, cand_alias)
        if not facilities:
            if cand_alias == alias and fac_id:
                return cand_alias, int(fac_id)
            continue

        if fac_id:
            for f in facilities:
                fid = f.get("facilityId") or f.get("id")
                if str(fid) == str(fac_id):
                    return cand_alias, int(fid)

        if len(facilities) == 1 and cand_alias == alias:
            fid = facilities[0].get("facilityId") or facilities[0].get("id")
            if fid is not None:
                return cand_alias, int(fid)

        # Fuzzy match facility name against course_name
        best_fid = None
        best_score = 0
        for f in facilities:
            fname = f.get("name") or f.get("courseName") or ""
            score = _name_match_score(course["course_name"], fname)
            if score > best_score:
                best_score = score
                best_fid = f.get("facilityId") or f.get("id")
        if best_fid is not None and best_score >= 1:
            return cand_alias, int(best_fid)

    return None


def scrape_kenna_course(
    session: requests.Session,
    course: Dict[str, Any],
    dates: List[str],
) -> Tuple[List[Dict[str, Any]], bool]:
    """Returns (slots, endpoint_reachable). If endpoint_reachable is False, caller may fallback to Playwright."""
    resolved = resolve_kenna_target(session, course)
    if not resolved:
        return [], False

    alias, fac_id = resolved
    headers = {
        **DEFAULT_HEADERS,
        "Origin": f"https://{alias}.book.teeitup.com",
        "Referer": f"https://{alias}.book.teeitup.com/",
        "x-be-alias": alias,
    }

    results: List[Dict[str, Any]] = []
    any_ok = False

    for d_str in dates:
        payload = None
        for path in ("/v2/tee-times", "/tee-times"):
            url = f"{KENNA_BASE}{path}?date={d_str}&facilityIds={fac_id}"
            try:
                resp = session.get(url, headers=headers, timeout=12)
                if resp.status_code == 200:
                    payload = resp.json()
                    any_ok = True
                    break
            except Exception:
                continue

        if not payload or not isinstance(payload, list):
            continue

        # Flatten either [{"teetimes": [...]}] or direct [...]
        raw_teetimes: List[Dict[str, Any]] = []
        for entry in payload:
            if isinstance(entry, dict) and isinstance(entry.get("teetimes"), list):
                raw_teetimes.extend(entry["teetimes"])
            elif isinstance(entry, dict) and ("teetime" in entry or " rates" in entry or "rates" in entry):
                raw_teetimes.append(entry)

        for tt in raw_teetimes:
            raw_iso = tt.get("teetime") or tt.get("startTime") or tt.get("time") or ""
            # Verify Pacific calendar date if ISO timestamp provided
            if "T" in raw_iso:
                try:
                    dt_pst = datetime.fromisoformat(raw_iso.replace("Z", "+00:00")).astimezone(PST)
                    if dt_pst.strftime("%Y-%m-%d") != d_str:
                        continue
                except Exception:
                    pass

            tf = format_time_fields(raw_iso)
            if not tf:
                continue
            hhmm, disp = tf

            rates = tt.get("rates") or []
            best_price: Optional[float] = None
            max_spots = int(tt.get("maxPlayers") or 0)
            holes = int(course.get("default_holes", 18))

            for r in rates:
                if not isinstance(r, dict):
                    continue
                allowed = r.get("allowedPlayers")
                if isinstance(allowed, list) and allowed:
                    max_spots = max(max_spots, max(int(x) for x in allowed))
                elif r.get("maxPlayers"):
                    max_spots = max(max_spots, int(r["maxPlayers"]))

                r_holes = r.get("holes")
                if r_holes in (9, 18):
                    holes = int(r_holes)

                for fee_key in ("greenFeeCart", "greenFeeWalking", "greenFee", "price", "rate"):
                    if r.get(fee_key) is not None:
                        p = normalize_price(r[fee_key])
                        if p > 0 and (best_price is None or p < best_price):
                            best_price = p

            if max_spots <= 0:
                max_spots = int(tt.get("availableSpots") or tt.get("players") or 4)
            if best_price is None:
                best_price = normalize_price(tt.get("price") or tt.get("greenFee") or 0.0)

            direct_url = f"https://{alias}.book.teeitup.com/?course={fac_id}&date={d_str}"
            results.append(
                make_slot(course, d_str, hhmm, disp, best_price, max_spots, holes, "kenna", direct_url)
            )

    return results, any_ok


# ---------------------------------------------------------------------------
# 2. FOREUP ADAPTER
# ---------------------------------------------------------------------------

def discover_foreup_ids(session: requests.Session, course: Dict[str, Any]) -> Optional[Tuple[str, str, str]]:
    cid = str(course["course_id"])
    if cid in _FOREUP_DISCOVERY_CACHE:
        return _FOREUP_DISCOVERY_CACHE[cid]

    sched = str(course.get("schedule_id") or "").strip()
    bclass = str(course.get("booking_class") or "").strip()
    b_url = course.get("booking_url", "")

    if sched and bclass:
        res = (sched, bclass, b_url)
        _FOREUP_DISCOVERY_CACHE[cid] = res
        return res

    # Inspect booking_url (or embedded foreupsoftware link on course page)
    urls_to_check = [b_url] if b_url else []
    for target in list(urls_to_check):
        try:
            r = session.get(target, headers={**DEFAULT_HEADERS, "Accept": "text/html,*/*"}, timeout=10)
            if r.status_code != 200:
                continue
            html = r.text
            m_link = re.search(
                r"https?://foreupsoftware\.com/index\.php/booking/(\d+)(?:/(\d+))?",
                html if "foreupsoftware.com" not in target else target + " " + html,
                re.I,
            )
            if m_link and "foreupsoftware.com" not in target:
                f_url = m_link.group(0)
                r2 = session.get(f_url, headers={**DEFAULT_HEADERS, "Accept": "text/html,*/*"}, timeout=10)
                if r2.status_code == 200:
                    html = r2.text
                    b_url = f_url

            if not sched:
                m_s = re.search(r'"schedule_id"\s*:\s*"?(\d+)"?', html)
                if m_s:
                    sched = m_s.group(1)
                elif m_link and m_link.group(2):
                    sched = m_link.group(2)

            if not bclass:
                m_b = re.search(r'"booking_class_id"\s*:\s*"?(\d+)"?', html)
                if m_b:
                    bclass = m_b.group(1)
        except Exception:
            continue

    if sched:
        res = (sched, bclass or "default", b_url)
        _FOREUP_DISCOVERY_CACHE[cid] = res
        return res

    _FOREUP_DISCOVERY_CACHE[cid] = None
    return None


def scrape_foreup_course(
    session: requests.Session,
    course: Dict[str, Any],
    dates: List[str],
) -> Tuple[List[Dict[str, Any]], bool]:
    ids = discover_foreup_ids(session, course)
    if not ids:
        return [], False

    schedule_id, booking_class, direct_url = ids
    results: List[Dict[str, Any]] = []
    any_ok = False

    for d_str in dates:
        dt = datetime.strptime(d_str, "%Y-%m-%d")
        foreup_date = dt.strftime("%m-%d-%Y")
        params: Dict[str, Any] = {
            "time": "all",
            "date": foreup_date,
            "holes": "all",
            "players": 0,
            "schedule_id": schedule_id,
            "schedule_ids[]": schedule_id,
            "specials_only": 0,
            "api_key": "no_limits",
        }
        if booking_class and booking_class != "default":
            params["booking_class"] = booking_class

        try:
            resp = session.get(FOREUP_TIMES_URL, params=params, headers=DEFAULT_HEADERS, timeout=12)
            if resp.status_code != 200:
                continue
            data = resp.json()
            if not isinstance(data, list):
                continue
            any_ok = True
            for item in data:
                if not isinstance(item, dict):
                    continue
                tf = format_time_fields(str(item.get("time") or ""))
                if not tf:
                    continue
                hhmm, disp = tf
                spots = int(item.get("available_spots") or item.get("available_spots_18") or 0)
                if spots <= 0:
                    continue
                price = normalize_price(
                    item.get("green_fee") or item.get("green_fee_18") or item.get("cart_fee") or 0.0,
                    cents_threshold=9999.0,
                )
                raw_holes = str(item.get("holes") or course.get("default_holes", 18))
                holes = 9 if raw_holes == "9" else 18
                results.append(
                    make_slot(course, d_str, hhmm, disp, price, spots, holes, "foreup", direct_url)
                )
        except Exception:
            continue

    return results, any_ok



def _iter_html_candidate_blocks(html: str, max_items: int = 400) -> List[str]:
    """Extracts candidate tee-time text blocks using BeautifulSoup if installed, else regex/stdlib."""
    if BeautifulSoup is not None:
        soup = BeautifulSoup(html, "html.parser")
        els = soup.select(
            "[class*='tee-time'], [class*='teetime'], [class*='TeeTime'], "
            "[data-testid*='tee'], .matrixRow, .teeTimeRow, tr, li"
        )
        out: List[str] = []
        for el in els[:max_items]:
            txt = " ".join(el.get_text(" ", strip=True).split())
            if 6 <= len(txt) <= 260:
                out.append(txt)
        return out

    # Pure-stdlib fallback
    blocks = re.findall(r"<(?:tr|li|div)[^>]*>(.*?)</(?:tr|li|div)>", html, flags=re.I | re.S)
    out = []
    for b in blocks[:max_items]:
        clean = " ".join(re.sub(r"<[^>]+>", " ", b).split())
        if 6 <= len(clean) <= 260:
            out.append(clean)
    return out

# ---------------------------------------------------------------------------
# 3. QUICK18 & CHRONOGOLF HTTP ADAPTERS
# ---------------------------------------------------------------------------

def scrape_quick18_course(
    session: requests.Session,
    course: Dict[str, Any],
    dates: List[str],
) -> Tuple[List[Dict[str, Any]], bool]:
    base = (course.get("quick18_url") or course.get("booking_url") or "").rstrip("/")
    if "quick18.com" not in base:
        return [], False

    results: List[Dict[str, Any]] = []
    any_ok = False
    for d_str in dates:
        ymd = d_str.replace("-", "")
        url = f"{base}/teetimes/searchmatrix?teedate={ymd}"
        try:
            r = session.get(url, headers={**DEFAULT_HEADERS, "Accept": "text/html,*/*"}, timeout=12)
            if r.status_code != 200:
                continue
            any_ok = True
            for txt in _iter_html_candidate_blocks(r.text, max_items=400):
                tf = format_time_fields(txt)
                if not tf:
                    continue
                hhmm, disp = tf
                m_price = re.search(r"\$\s*(\d{1,3}(?:\.\d{2})?)", txt)
                price = float(m_price.group(1)) if m_price else 0.0
                m_spots = re.search(r"(?:1\s*(?:to|-)\s*([1-4])|([1-4])\s*(?:players?|golfers?|spots?))", txt, re.I)
                spots = int(m_spots.group(1) or m_spots.group(2)) if m_spots else 4
                results.append(
                    make_slot(
                        course,
                        d_str,
                        hhmm,
                        disp,
                        price,
                        spots,
                        int(course.get("default_holes", 18)),
                        "quick18",
                        url,
                    )
                )
        except Exception:
            continue
    return results, any_ok


# ---------------------------------------------------------------------------
# 4. UNIVERSAL PLAYWRIGHT SNIFFER + DOM PARSER
# ---------------------------------------------------------------------------

def _extract_slots_from_json_blob(
    blob: Any,
    course: Dict[str, Any],
    default_date: str,
    page_url: str,
) -> List[Dict[str, Any]]:
    """Recursively extracts tee-time records from intercepted XHR/Fetch JSON responses."""
    found: List[Dict[str, Any]] = []

    def walk(node: Any) -> None:
        if isinstance(node, list):
            for el in node:
                walk(el)
        elif isinstance(node, dict):
            time_val = (
                node.get("teetime")
                or node.get("teeTime")
                or node.get("tee_time")
                or node.get("startTime")
                or node.get("start_time")
                or node.get("time")
            )
            has_rate_clue = any(
                k in node
                for k in (
                    "rates",
                    "green_fee",
                    "greenFee",
                    "greenFeeCart",
                    "price",
                    "available_spots",
                    "availableSpots",
                    "maxPlayers",
                    "players",
                    "minPlayers",
                )
            )
            if isinstance(time_val, str) and has_rate_clue:
                tf = format_time_fields(time_val)
                if tf:
                    hhmm, disp = tf
                    slot_date = default_date
                    m_d = re.search(r"(202\d-[01]\d-[0-3]\d)", time_val)
                    if m_d:
                        slot_date = m_d.group(1)
                    if "T" in time_val:
                        try:
                            dt_pst = datetime.fromisoformat(time_val.replace("Z", "+00:00")).astimezone(PST)
                            slot_date = dt_pst.strftime("%Y-%m-%d")
                        except Exception:
                            pass

                    spots = int(
                        node.get("available_spots")
                        or node.get("availableSpots")
                        or node.get("maxPlayers")
                        or 0
                    )
                    price = normalize_price(
                        node.get("green_fee")
                        or node.get("greenFee")
                        or node.get("price")
                        or 0.0
                    )
                    holes = int(node.get("holes") or course.get("default_holes", 18))

                    if isinstance(node.get("rates"), list):
                        for r in node["rates"]:
                            if isinstance(r, dict):
                                ap = r.get("allowedPlayers")
                                if isinstance(ap, list) and ap:
                                    spots = max(spots, max(int(x) for x in ap))
                                for fk in ("greenFeeCart", "greenFeeWalking", "greenFee", "price"):
                                    if r.get(fk) is not None:
                                        p = normalize_price(r[fk])
                                        if p > 0 and (price == 0.0 or p < price):
                                            price = p

                    if spots <= 0:
                        spots = 4
                    found.append(
                        make_slot(course, slot_date, hhmm, disp, price, spots, holes, "playwright", page_url)
                    )

            for v in node.values():
                if isinstance(v, (dict, list)):
                    walk(v)

    walk(blob)
    return found


def _extract_slots_from_dom_html(
    html: str,
    course: Dict[str, Any],
    tee_date: str,
    page_url: str,
) -> List[Dict[str, Any]]:
    """Fallback DOM parser for server-rendered or widget-rendered tee sheets."""
    slots: List[Dict[str, Any]] = []
    for txt in _iter_html_candidate_blocks(html, max_items=400):
        tf = format_time_fields(txt)
        if not tf:
            continue
        m_price = re.search(r"\$\s*(\d{2,3}(?:\.\d{2})?)", txt)
        if not m_price:
            continue
        hhmm, disp = tf
        price = float(m_price.group(1))
        m_spots = re.search(
            r"(?:1\s*(?:to|-)\s*([1-4])|([1-4])\s*(?:players?|spots?|golfers?))",
            txt,
            re.I,
        )
        spots = int(m_spots.group(1) or m_spots.group(2)) if m_spots else 4
        slots.append(
            make_slot(
                course,
                tee_date,
                hhmm,
                disp,
                price,
                spots,
                int(course.get("default_holes", 18)),
                "playwright",
                page_url,
            )
        )
    return slots


async def scrape_playwright_batch(
    courses: List[Dict[str, Any]],
    dates: List[str],
    headless: bool = True,
    max_pages: int = 3,
) -> List[Dict[str, Any]]:
    if not courses:
        return []

    try:
        from playwright.async_api import async_playwright
    except ImportError:
        print("  [!] Playwright not installed; skipping browser fallback.", flush=True)
        return []

    # Scan up to first 3 target dates per Playwright site to stay fast inside CI 15m limits
    pw_dates = dates[:3]
    collected: List[Dict[str, Any]] = []
    sem = asyncio.Semaphore(max_pages)

    async with async_playwright() as p:
        browser = await p.chromium.launch(
            headless=headless,
            args=["--no-sandbox", "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled"],
        )
        context = await browser.new_context(
            user_agent=DEFAULT_UA,
            viewport={"width": 1366, "height": 900},
            locale="en-US",
            timezone_id="America/Los_Angeles",
        )
        await context.add_init_script(
            "Object.defineProperty(navigator, 'webdriver', {get: () => undefined});"
        )

        async def run_one(course: Dict[str, Any]) -> List[Dict[str, Any]]:
            base_url = course.get("booking_url", "")
            if not base_url:
                return []
            course_slots: List[Dict[str, Any]] = []

            async with sem:
                page = await context.new_page()
                captured_blobs: List[Tuple[str, Any]] = []

                async def on_response(resp: Any) -> None:
                    try:
                        ctype = (resp.headers.get("content-type") or "").lower()
                        if "json" in ctype and resp.status == 200:
                            url_l = resp.url.lower()
                            if any(
                                k in url_l
                                for k in ("tee", "time", "avail", "book", "schedule", "search", "kenna", "foreup", "cps")
                            ):
                                data = await resp.json()
                                captured_blobs.append((resp.url, data))
                    except Exception:
                        pass

                page.on("response", on_response)

                try:
                    for idx, d_str in enumerate(pw_dates):
                        captured_blobs.clear()
                        target_url = base_url
                        if "date=" in target_url:
                            target_url = re.sub(r"date=[^&]+", f"date={d_str}", target_url)
                        elif idx > 0 and "book.teeitup.com" in target_url:
                            sep = "&" if "?" in target_url else "?"
                            target_url = f"{target_url}{sep}date={d_str}"
                        elif idx > 0:
                            # Non-parameterized marketing landing pages only need 1 load
                            break

                        await page.goto(target_url, wait_until="domcontentloaded", timeout=20000)
                        await page.wait_for_timeout(3500)

                        # Also inspect child iframes (TeeItUp / ForeUP / CPS / EZLinks widgets)
                        for frame in page.frames:
                            f_url = frame.url or ""
                            if "book.teeitup.com" in f_url and idx == 0 and len(pw_dates) > 1:
                                m_alias = re.search(r"https?://([a-z0-9-]+)\.book\.teeitup\.com", f_url, re.I)
                                if m_alias:
                                    course["alias"] = m_alias.group(1).lower()

                        day_slots: List[Dict[str, Any]] = []
                        for _, blob in captured_blobs:
                            day_slots.extend(_extract_slots_from_json_blob(blob, course, d_str, page.url))

                        if not day_slots:
                            html = await page.content()
                            day_slots.extend(_extract_slots_from_dom_html(html, course, d_str, page.url))
                            for frame in page.frames[1:]:
                                try:
                                    f_html = await frame.content()
                                    day_slots.extend(_extract_slots_from_dom_html(f_html, course, d_str, frame.url or page.url))
                                except Exception:
                                    pass

                        course_slots.extend(day_slots)
                except Exception as exc:
                    print(f"  [PW] {course['course_name']}: {type(exc).__name__}", flush=True)
                finally:
                    await page.close()

            if course_slots:
                print(f"  [PW] {course['course_name']}: {len(course_slots)} tee times", flush=True)
            return course_slots

        tasks = [run_one(c) for c in courses]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for r in results:
            if isinstance(r, list):
                collected.extend(r)

        await browser.close()

    return collected


# ---------------------------------------------------------------------------
# DEDUPLICATION & WEBHOOK INGESTION
# ---------------------------------------------------------------------------

def deduplicate_slots(slots: List[Dict[str, Any]], valid_dates: List[str]) -> List[Dict[str, Any]]:
    valid_set = set(valid_dates)
    dedup: Dict[Tuple[str, str, str, int], Dict[str, Any]] = {}
    for s in slots:
        if s["tee_date"] not in valid_set:
            continue
        key = (s["course_id"], s["tee_date"], s["tee_time"], int(s["holes"]))
        prev = dedup.get(key)
        if prev is None:
            dedup[key] = s
        else:
            # Prefer higher spot count or non-zero price
            if s["available_spots"] > prev["available_spots"] or (prev["price"] == 0 and s["price"] > 0):
                dedup[key] = s

    ordered = sorted(
        dedup.values(),
        key=lambda x: (x["tee_date"], x["miles_from_pico"], x["course_id"], x["tee_time"]),
    )
    return ordered


def sync_course_ids_with_live_app(courses: List[Dict[str, Any]], app_origin: str = "https://theswingersgolf.com") -> None:
    """
    Best-effort startup sync: inspects public.courses on the live app (if reachable via
    public anon REST) so every course_id matches the exact integer primary key in Supabase.
    """
    for idx, c in enumerate(courses, start=1):
        c["_fallback_id"] = idx
        if not isinstance(c.get("course_id"), int):
            try:
                c["course_id"] = int(c["course_id"])
            except Exception:
                c["course_id"] = idx

    if requests is None:
        return

    try:
        html_resp = requests.get(app_origin, headers={**DEFAULT_HEADERS, "Accept": "text/html"}, timeout=6)
        if html_resp.status_code != 200:
            return
        scripts = re.findall(r'src=["\'](/assets/[^"\']+\.js)["\']', html_resp.text)
        sb_url = ""
        sb_key = ""
        for s_path in scripts[:4]:
            js_resp = requests.get(f"{app_origin.rstrip('/')}{s_path}", headers=DEFAULT_HEADERS, timeout=6)
            if js_resp.status_code != 200:
                continue
            m_url = re.search(r"https://[a-z0-9]+\.supabase\.co", js_resp.text)
            m_key = re.search(r"eyJ[A-Za-z0-9_-]{20,}\.eyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{20,}", js_resp.text)
            if m_url and m_key:
                sb_url = m_url.group(0)
                sb_key = m_key.group(0)
                break

        if not (sb_url and sb_key):
            return

        c_resp = requests.get(
            f"{sb_url}/rest/v1/courses?select=*",
            headers={**DEFAULT_HEADERS, "apikey": sb_key, "Authorization": f"Bearer {sb_key}"},
            timeout=6,
        )
        if c_resp.status_code != 200:
            return
        db_rows = c_resp.json()
        if not isinstance(db_rows, list) or not db_rows:
            return

        # Check if public.courses uses integer IDs
        int_rows = []
        for r in db_rows:
            rid = r.get("id") if r.get("id") is not None else r.get("course_id")
            rname = r.get("name") or r.get("course_name") or ""
            if isinstance(rid, int) and rname:
                int_rows.append((rid, str(rname)))

        if not int_rows:
            return

        matched = 0
        for c in courses:
            cname = c["course_name"].lower().strip()
            best_id = None
            best_score = 0
            for rid, rname in int_rows:
                if rname.lower().strip() == cname:
                    best_id = rid
                    best_score = 999
                    break
                sc = _name_match_score(c["course_name"], rname)
                if sc > best_score:
                    best_score = sc
                    best_id = rid
            if best_id is not None and best_score >= 2:
                c["course_id"] = best_id
                matched += 1

        if matched:
            print(f"[SYNC] Matched {matched}/{len(courses)} courses to live Supabase courses table IDs.", flush=True)
    except Exception:
        pass


def push_to_swingers_webhook(
    slots: List[Dict[str, Any]],
    scanned_dates: List[str],
    ingest_url: str,
    sync_secret: str,
    replace_all: bool = False,
) -> bool:
    if not sync_secret:
        print(
            "[ERROR] SWINGERS_SYNC_SECRET is empty! Set it in .env or GitHub Actions Secrets.",
            file=sys.stderr,
            flush=True,
        )
        return False

    headers = {
        "Content-Type": "application/json",
        "x-swingers-secret": sync_secret,
        "Authorization": f"Bearer {sync_secret}",
        "User-Agent": "SwingersAggregator/2.1",
    }

    total = len(slots)
    if total == 0:
        print("[WARN] 0 tee times scraped; skipping webhook POST so existing live data is preserved.", flush=True)
        return True

    def post_batch(chunk: List[Dict[str, Any]], is_first_batch: bool) -> Tuple[bool, int, str]:
        payload: Dict[str, Any] = {
            "tee_times": chunk,
            "replace_all": bool(replace_all and is_first_batch),
        }
        if is_first_batch and scanned_dates:
            payload["replace_dates"] = scanned_dates

        last_status = 0
        last_text = ""
        for attempt in range(1, 4):
            try:
                resp = requests.post(ingest_url, headers=headers, json=payload, timeout=45)
                last_status = resp.status_code
                last_text = resp.text
                if 200 <= resp.status_code < 300:
                    return True, resp.status_code, resp.text
                # Don't retry 3x if it's a deterministic FK constraint error we can auto-filter
                if "foreign key" in resp.text.lower() or "23503" in resp.text:
                    return False, resp.status_code, resp.text
            except Exception as exc:
                last_text = str(exc)
            time.sleep(2 * attempt)
        return False, last_status, last_text

    chunks = [slots[i : i + BATCH_SIZE] for i in range(0, total, BATCH_SIZE)]
    print(f"[PUSH] Sending {total} live tee times across {len(chunks)} batch(es) to {ingest_url} ...", flush=True)

    first_batch_cleared = False
    for idx, chunk in enumerate(chunks):
        ok, status, err_body = post_batch(chunk, is_first_batch=(not first_batch_cleared))
        if ok:
            first_batch_cleared = True
            print(
                f"  -> Batch {idx + 1}/{len(chunks)} OK (HTTP {status}, {len(chunk)} rows)",
                flush=True,
            )
            continue

        body_preview = (err_body or "")[:300].replace("\n", " ")
        print(f"  -> Batch {idx + 1} HTTP {status}: {body_preview}", file=sys.stderr, flush=True)

        # If a single unseeded course_id triggered a foreign-key error, push per-course so all valid courses succeed
        if "foreign key" in (err_body or "").lower() or "23503" in (err_body or ""):
            print("  -> Detected unseeded course_id foreign-key constraint; retrying per course...", flush=True)
            by_course: Dict[int, List[Dict[str, Any]]] = {}
            for row in chunk:
                by_course.setdefault(int(row["course_id"]), []).append(row)

            recovered = 0
            for cid, c_rows in by_course.items():
                c_ok, _, _ = post_batch(c_rows, is_first_batch=(not first_batch_cleared))
                if c_ok:
                    first_batch_cleared = True
                    recovered += len(c_rows)
                else:
                    print(f"     [SKIP] course_id={cid} ({c_rows[0]['course_name']}) not in DB courses table yet.", flush=True)
            if recovered > 0:
                print(f"  -> Batch {idx + 1} recovered {recovered}/{len(chunk)} rows!", flush=True)
                continue

        return False

    return True


# ---------------------------------------------------------------------------
# MAIN ORCHESTRATOR
# ---------------------------------------------------------------------------

def run_once(args: argparse.Namespace) -> int:
    if requests is None:
        print("[ERROR] 'requests' is not installed. Run: pip install -r requirements.txt", file=sys.stderr)
        return 1
    config_path = Path(args.config)
    if not config_path.exists():
        print(f"[ERROR] Config file not found: {config_path}", file=sys.stderr)
        return 1

    with config_path.open("r", encoding="utf-8") as f:
        courses: List[Dict[str, Any]] = json.load(f)

    sync_course_ids_with_live_app(courses)

    if args.only:
        filters = [tok.strip().lower() for tok in args.only.split(",") if tok.strip()]
        courses = [
            c
            for c in courses
            if any(
                f == str(c.get("course_id", "")).lower()
                or f in str(c.get("slug", "")).lower()
                or f in c["course_name"].lower()
                for f in filters
            )
        ]

    if args.engines:
        eng_set = {tok.strip().lower() for tok in args.engines.split(",") if tok.strip()}
        courses = [c for c in courses if c.get("engine", "").lower() in eng_set]

    now_pst = datetime.now(PST)
    if args.date:
        target_dates = [args.date.strip()]
    else:
        num_days = max(1, int(args.days))
        target_dates = [(now_pst + timedelta(days=offset)).strftime("%Y-%m-%d") for offset in range(num_days)]

    print(
        f"=== THE SWINGERS TEE-TIME AGGREGATOR ===\n"
        f"Time (PST): {now_pst:%Y-%m-%d %I:%M:%S %p}\n"
        f"Courses:    {len(courses)} selected\n"
        f"Dates:      {target_dates[0]} -> {target_dates[-1]} ({len(target_dates)} day(s))",
        flush=True,
    )

    api_courses = [c for c in courses if c.get("engine", "").lower() in ("kenna", "foreup", "quick18")]
    pw_courses = [c for c in courses if c.get("engine", "").lower() not in ("kenna", "foreup", "quick18")]

    all_slots: List[Dict[str, Any]] = []
    fallback_for_pw: List[Dict[str, Any]] = []

    def process_api_course(course: Dict[str, Any]) -> Tuple[Dict[str, Any], List[Dict[str, Any]], bool]:
        eng = course.get("engine", "").lower()
        with requests.Session() as sess:
            if eng == "kenna":
                slots, ok = scrape_kenna_course(sess, course, target_dates)
            elif eng == "foreup":
                slots, ok = scrape_foreup_course(sess, course, target_dates)
            elif eng == "quick18":
                slots, ok = scrape_quick18_course(sess, course, target_dates)
            else:
                slots, ok = [], False
        return course, slots, ok

    if api_courses:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
            futs = [pool.submit(process_api_course, c) for c in api_courses]
            for fut in concurrent.futures.as_completed(futs):
                course, slots, ok = fut.result()
                if slots:
                    print(f"  [API:{course['engine']}] {course['course_name']}: {len(slots)} tee times", flush=True)
                    all_slots.extend(slots)
                elif not ok and not args.no_browser_fallback:
                    fallback_for_pw.append(course)

    combined_pw = pw_courses + fallback_for_pw
    if combined_pw and not args.no_browser_fallback:
        print(f"[BROWSER] Scanning {len(combined_pw)} course portal(s) via headless Chromium...", flush=True)
        pw_slots = asyncio.run(
            scrape_playwright_batch(
                combined_pw,
                target_dates,
                headless=not args.visible,
                max_pages=min(4, max(1, args.workers // 2)),
            )
        )
        all_slots.extend(pw_slots)

    clean_slots = deduplicate_slots(all_slots, target_dates)
    courses_with_times = len({s["course_id"] for s in clean_slots})
    print(
        f"[SUMMARY] {len(clean_slots)} unique live tee times across {courses_with_times} SoCal courses.",
        flush=True,
    )

    if args.dry_run:
        preview_file = Path("last_scrape_preview.json")
        with preview_file.open("w", encoding="utf-8") as f:
            json.dump(
                {
                    "generated_at": now_pst.isoformat(),
                    "replace_dates": target_dates,
                    "count": len(clean_slots),
                    "tee_times": clean_slots[:250],
                },
                f,
                indent=2,
            )
        print(f"[DRY-RUN] Saved preview to {preview_file} (webhook POST skipped).", flush=True)
        return 0

    ingest_url = os.getenv(
        "SWINGERS_INGEST_URL",
        os.getenv("INGEST_URL", "https://theswingersgolf.com/api/public/ingest-tee-times"),
    ).strip()
    sync_secret = os.getenv("SWINGERS_SYNC_SECRET", os.getenv("SYNC_SECRET", "")).strip()

    ok = push_to_swingers_webhook(
        clean_slots,
        target_dates,
        ingest_url=ingest_url,
        sync_secret=sync_secret,
        replace_all=args.replace_all,
    )
    return 0 if ok else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="The Swingers 24/7 SoCal Tee-Time Aggregator")
    p.add_argument("--days", type=int, default=7, help="Number of days ahead to scrape (default: 7)")
    p.add_argument("--date", type=str, default="", help="Scrape a single YYYY-MM-DD date")
    p.add_argument("--config", type=str, default="courses_config.json", help="Path to courses_config.json")
    p.add_argument("--engines", type=str, default="", help="Comma-separated engine filter (kenna,foreup,playwright)")
    p.add_argument("--only", type=str, default="", help="Comma-separated course_id or course_name filter")
    p.add_argument("--workers", type=int, default=8, help="Concurrent worker threads (default: 8)")
    p.add_argument("--dry-run", action="store_true", help="Scrape and save preview JSON without posting to webhook")
    p.add_argument("--visible", action="store_true", help="Run Chromium in visible window for local debugging")
    p.add_argument("--replace-all", action="store_true", help="Set replace_all=true on first webhook batch")
    p.add_argument("--no-browser-fallback", action="store_true", help="Skip Playwright browser pass")
    p.add_argument("--loop", type=int, default=0, help="Repeat continuously every N minutes (0 = run once)")
    return p


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    if args.loop and args.loop > 0:
        interval_secs = max(60, args.loop * 60)
        while True:
            code = run_once(args)
            print(f"[LOOP] Exit code {code}. Sleeping {args.loop} minute(s)...\n", flush=True)
            time.sleep(interval_secs)
    else:
        return run_once(args)


if __name__ == "__main__":
    sys.exit(main())

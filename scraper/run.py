#!/usr/bin/env python3
"""
Al Massa Mall price tracker.

1. Reads every product published on almassamall.com (the site's own product feed).
2. Reads competitor prices:
     - Tamkeen      : full catalogue (paged API used by their website)
     - Al Manea     : search page per model number
     - Alam Al Ajhiza (devicesworld.sa): search page per model number
3. Matches products by model number and writes docs/data/latest.json
   plus a daily price history (docs/data/history/YYYY-MM-DD.json).

Run:  python scraper/run.py            (live)
      python scraper/run.py --offline  (uses tests/fixtures, for testing)
"""
from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import traceback
import datetime as dt
import html as htmllib
import json
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "docs" / "data"
HIST = DATA / "history"
CACHE = DATA / "match_cache.json"
FIX = ROOT / "tests" / "fixtures"

KSA = dt.timezone(dt.timedelta(hours=3))
NOW = dt.datetime.now(KSA)
TODAY = NOW.date()

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")
HEADERS = {"User-Agent": UA, "Accept-Language": "ar,en;q=0.8"}

MASSA_FEED = "https://almassamall.com/Dashboard/backend/products_feed.php?format=lite"
TAMKEEN_API = "https://partners.tamkeenstores.com.sa/api/frontend/get-search-page-data/Jeddah?page={page}"
ALMANEA_SEARCH = "https://www.almanea.sa/search?q={q}"
DW_BASE = "https://devicesworld.sa"
DW_CATEGORIES = [  # top-level categories of devicesworld.sa ("عرض الكل" links)
    "/%D8%A7%D8%AC%D9%87%D8%B2%D8%A9-%D8%A7%D9%84%D8%AA%D9%83%D9%8A%D9%8A%D9%81/c888038146",
    "/%D8%A7%D9%84%D8%A7%D9%81%D8%B1%D8%A7%D9%86/c78853137",
    "/%D8%A7%D9%84%D8%AB%D9%84%D8%A7%D8%AC%D8%A7%D8%AA/c860781083",
    "/%D8%A7%D9%84%D9%81%D8%B1%D9%8A%D8%B2%D8%B1%D8%A7%D8%AA/c1108828771",
    "/%D8%BA%D8%B3%D8%A7%D9%84%D8%A7%D8%AA-%D8%A7%D9%84%D9%85%D9%84%D8%A7%D8%A8%D8%B3/c1000853358",
    "/%D8%BA%D8%B3%D8%A7%D9%84%D8%A7%D8%AA-%D8%A7%D9%84%D8%B5%D8%AD%D9%88%D9%86/c1559784043",
    "/%D9%85%D8%A8%D8%B1%D8%AF%D8%A7%D8%AA-%D8%A7%D9%84%D9%85%D9%8A%D8%A7%D8%A9/c1250473846",
    "/%D9%85%D9%8A%D9%83%D8%B1%D9%88%D9%88%D9%8A%D9%81/c501494642",
    "/%D8%A7%D9%84%D9%85%D9%83%D8%A7%D9%86%D8%B3/c192188541",
    "/%D9%85%D9%83%D9%88%D8%A7%D8%A9/c1390419065",
    "/%D8%A7%D9%84%D8%AF%D9%81%D8%A7%D9%8A%D8%A7%D8%AA/c442341445",
    "/%D8%A7%D9%84%D8%AA%D9%84%D9%81%D8%B2%D9%8A%D9%88%D9%86%D8%A7%D8%AA/c334292288",
    "/%D8%A3%D8%AC%D9%87%D8%B2%D8%A9-%D8%AA%D8%AD%D8%B6%D9%8A%D8%B1-%D8%A7%D9%84%D8%B7%D8%B9%D8%A7%D9%85/c158548547",
    "/%D9%85%D9%86%D9%82%D9%8A%D8%A7%D8%AA-%D8%A7%D9%84%D9%87%D9%88%D8%A7%D8%A1/c84562268",
    "/%D8%A7%D9%84%D9%85%D8%AC%D9%81%D9%81%D8%A7%D8%AA/c1204325882",
]

TAMKEEN_REFRESH_MIN = 60        # Tamkeen allows ~1 request/second, so its 138-page catalogue is re-read hourly
UNMATCHED_RECHECK_DAYS = 7      # a model not found at a store is searched again after 7 days
# Pace per store (seconds between requests, parallel requests). Tamkeen answers
# "429 too many requests" above about one request a second, Al Manea is fine at ~3/s.
PACE = {"massa": (0.5, 1), "almanea": (0.35, 4), "tamkeen": (1.0, 1), "dw": (1.2, 1)}

OFFLINE = False
CYCLE_START = time.time()
LOG: list[str] = []


def log(msg: str) -> None:
    print(msg, flush=True)
    LOG.append(msg)


# ---------------------------------------------------------------- helpers
def norm(code: str | None) -> str:
    """Model number for comparison: upper case, letters and digits only."""
    return re.sub(r"[^A-Z0-9]", "", str(code or "").upper())


def is_model(code: str) -> bool:
    n = norm(code)
    return len(n) >= 5 and bool(re.search(r"[A-Z]", n)) and bool(re.search(r"\d", n))


def model_match(a: str, b: str) -> str | None:
    """'exact' if identical, 'near' if one is the other plus a short suffix (e.g. /15, color code)."""
    a, b = norm(a), norm(b)
    if not a or not b:
        return None
    if a == b:
        return "exact"
    short, long_ = sorted((a, b), key=len)
    if len(short) >= 7 and long_.startswith(short) and len(long_) - len(short) <= 3:
        return "near"
    return None


def num(x) -> float | None:
    try:
        v = float(str(x).replace(",", ""))
        return v if v > 0 else None
    except (TypeError, ValueError):
        return None


def parse_date(s: str | None) -> dt.date | None:
    s = (s or "").strip()
    for fmt in ("%d-%m-%Y", "%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%d/%m/%Y"):
        try:
            return dt.datetime.strptime(s[:19] if " " in s else s[:10], fmt).date()
        except ValueError:
            continue
    return None


class Client:
    def __init__(self, name: str):
        self.name = name
        self.delay, self.workers = PACE.get(name, (1.0, 1))
        self.s = requests.Session()
        self.s.headers.update(HEADERS)
        self.next_at = 0.0
        self.lock = threading.Lock()
        self.s.mount("https://", requests.adapters.HTTPAdapter(pool_connections=8, pool_maxsize=8))
        self.errors = 0
        self.requests = 0
        self.consecutive_fail = 0
        self.blocked = False
        self.statuses: dict[int, int] = {}

    def get(self, url: str, **kw) -> requests.Response | None:
        if self.blocked:
            return None
        for attempt in range(2):
            with self.lock:
                now = time.time()
                slot = max(now, self.next_at)
                self.next_at = slot + self.delay
            if slot > now:
                time.sleep(slot - now)
            self.requests += 1
            try:
                r = self.s.get(url, timeout=(10, 25), **kw)
                self.statuses[r.status_code] = self.statuses.get(r.status_code, 0) + 1
                if r.status_code == 200:
                    self.consecutive_fail = 0
                    return r
                if r.status_code in (403, 429, 503):
                    try:
                        pause = min(float(r.headers.get("Retry-After", "")), 30)
                    except ValueError:
                        pause = 8 * (attempt + 1)
                    with self.lock:                      # slow every worker down, not just this one
                        self.next_at = max(self.next_at, time.time() + pause)
                    continue
                break
            except requests.RequestException:
                self.statuses[-1] = self.statuses.get(-1, 0) + 1
                time.sleep(3)
        self.errors += 1
        self.consecutive_fail += 1
        if self.consecutive_fail >= 15:
            self.blocked = True
            log(f"{self.name}: 15 failed requests in a row (status counts {self.statuses}) - skipping this store for today")
        return None


# ---------------------------------------------------------------- Al Massa
def massa_price(p: dict) -> tuple[float | None, float | None]:
    """Price a customer pays today, and the crossed-out 'before' price."""
    price = num(p.get("price"))
    disc = num(p.get("discountedPrice"))
    end = parse_date(p.get("discountEndDate"))
    if disc and price and disc < price and (end is None or end >= TODAY):
        current = disc
    else:
        current = price
    before = max([v for v in (num(p.get("originalPrice")), num(p.get("regularPrice")), price) if v] or [0]) or None
    if before and current and before <= current:
        before = None
    return current, before


def load_massa(prev_latest: dict | None = None) -> list[dict] | None:
    if OFFLINE:
        feed = json.loads((FIX / "massa_feed.json").read_text())
    else:
        c = Client("massa")
        feed = None
        for attempt in range(3):
            r = c.get(f"{MASSA_FEED}&_v={int(time.time())}", headers={"Accept": "application/json,*/*",
                                                                     "Referer": "https://almassamall.com/"})
            if r is not None:
                try:
                    feed = r.json()
                    break
                except ValueError:
                    pass
            time.sleep(5 * (attempt + 1))
        if feed is None:
            log(f"Al Massa feed could not be read (http {c.statuses}) - keeping the last good Al Massa prices")
            if prev_latest and prev_latest.get("products"):
                return [{k: v for k, v in r.items() if k not in ("comp", "cheapest", "gap", "status", "change")}
                        for r in prev_latest["products"]]
            raise SystemExit("Could not read the Al Massa product feed and there is no earlier copy")
    out = []
    for p in feed["products"]:
        cur, before = massa_price(p)
        out.append({
            "sku": str(p["sku"]).strip(),
            "name": (p.get("titleAr") or "").strip(),
            "name_en": (p.get("titleEn") or "").strip(),
            "brand": p.get("brand") or "",
            "category": p.get("category") or "",
            "sub_category": p.get("subCategory") or "",
            "family": p.get("family") or "",
            "price": cur,
            "before": before,
            "in_stock": (p.get("totalStock") or 0) > 0,
            "image": p.get("image") or "",
            "url": f"https://almassamall.com/product-{p['sku']}",
        })
    log(f"Al Massa: {len(out)} products in feed (version {feed.get('version')})")
    return out


# ---------------------------------------------------------------- Tamkeen
def tamkeen_item(q: dict) -> dict:
    price = num(q.get("price"))
    sale = num(q.get("sale_price"))
    cur = sale if sale and (not price or sale <= price) else price
    flash, exp = num(q.get("flash_sale_price")), q.get("flash_sale_expiry")
    if flash and exp:
        try:
            if dt.datetime.fromisoformat(exp).replace(tzinfo=KSA) > NOW and (not cur or flash < cur):
                cur = flash
        except ValueError:
            pass
    return {
        "model": q.get("sku") or "",
        "name": q.get("name_arabic") or q.get("name") or "",
        "price": cur,
        "before": price if price and cur and price > cur else None,
        "url": f"https://tamkeenstores.com.sa/ar/product/{q.get('slug')}",
    }


def load_tamkeen(pages_per_cycle: int = 0) -> list[dict]:
    """Tamkeen's whole catalogue (138 pages, ~1 request/second allowed).

    pages_per_cycle = 0 reads every page. Otherwise only the N pages read longest ago are
    refreshed this cycle and the rest come from the saved copy, so the whole catalogue is
    renewed every few cycles without making any single cycle slow.
    """
    saved = DATA / "tamkeen.json"
    store = {"pages": {}, "last_page": 0}
    if saved.exists() and not OFFLINE:
        try:
            store = json.loads(saved.read_text())
            store.setdefault("pages", {})
        except (ValueError, json.JSONDecodeError):
            pass
    if OFFLINE:
        j = json.loads((FIX / "tamkeen_p1.json").read_text())
        return [i for i in (tamkeen_item(q) for q in j["productData"]["products"]["data"]) if i["price"]]

    c = Client("tamkeen")

    def read(page: int) -> bool:
        r = c.get(TAMKEEN_API.format(page=page), headers={"Accept": "application/json"})
        if r is None:
            return False
        try:
            prod = r.json()["productData"]["products"]
        except (ValueError, KeyError, TypeError):
            return False
        store["last_page"] = int(prod.get("last_page") or store.get("last_page") or 0)
        store["pages"][str(page)] = {"read_at": NOW.isoformat(timespec="seconds"),
                                     "items": [i for i in (tamkeen_item(q) for q in prod["data"]) if i["price"]]}
        return True

    if not store.get("last_page"):
        read(1)
    last = store.get("last_page") or 0
    for k in [k for k in store["pages"] if int(k) > last]:
        del store["pages"][k]
    order = sorted(range(1, last + 1), key=lambda pg: store["pages"].get(str(pg), {}).get("read_at", ""))
    todo = order if not pages_per_cycle else order[:pages_per_cycle]
    ok = sum(read(pg) for pg in todo if not c.blocked)
    items = [i for pg in store["pages"].values() for i in pg["items"]]
    oldest = min((pg["read_at"] for pg in store["pages"].values()), default="")
    log(f"Tamkeen: refreshed {ok}/{len(todo)} pages, catalogue {len(items)} products from "
        f"{len(store['pages'])}/{last} pages, oldest page read {oldest[11:16]} (http {c.statuses})")
    saved.write_text(json.dumps(store, ensure_ascii=False, separators=(",", ":")))
    return items


# ---------------------------------------------------------------- Al Manea
def parse_almanea(text: str) -> list[dict]:
    m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', text, re.S)
    if not m:
        return []
    try:
        res = json.loads(m.group(1))["props"]["pageProps"]["searchResults"]["products"]
    except (KeyError, TypeError, json.JSONDecodeError):
        return []
    out = []
    for p in res:
        pw = p.get("prices_with_tax") or {}
        cur = num(pw.get("price")) or num(pw.get("discounted_price"))
        orig = num(pw.get("original_price")) or num(p.get("price"))
        out.append({
            "model": p.get("model") or "",
            "name": p.get("name") or "",
            "price": round(cur, 2) if cur else None,
            "before": round(orig, 2) if orig and cur and orig > cur + 0.5 else None,
            "url": f"https://www.almanea.sa/product/{p.get('rewrite_url')}" if p.get("rewrite_url") else "",
        })
    return out


# ---------------------------------------------------------------- Alam Al Ajhiza (Salla store)
def parse_salla(text: str) -> list[dict]:
    m = re.search(r'id="salla-product-schema-script"[^>]*>(.*?)</script>', text, re.S)
    if not m:
        return []
    try:
        lst = json.loads(m.group(1)).get("itemListElement", [])
    except json.JSONDecodeError:
        return []
    out = []
    for e in lst:
        it = e.get("item", {})
        o = it.get("offers", {}) or {}
        cur = num(o.get("price"))
        before = num((o.get("priceSpecification") or {}).get("price"))
        out.append({
            "model": str(it.get("sku") or ""),
            "name": htmllib.unescape(it.get("name", "")),
            "text": htmllib.unescape(it.get("name", "") + " " + it.get("description", "")),
            "price": cur,
            "before": before if before and cur and before > cur else None,
            "url": it.get("url", ""),
            "available": "InStock" in str(o.get("availability", "")),
        })
    return out


def dw_item(d: dict) -> dict:
    """One product as devicesworld.sa's own page loads it (Salla storefront data)."""
    cur = num(d.get("price")) or num(d.get("sale_price"))
    before = num(d.get("regular_price"))
    desc = re.sub(r"<[^>]+>", " ", htmllib.unescape(str(d.get("description") or "")))
    return {
        "model": str(d.get("sku") or d.get("mpn") or d.get("gtin") or ""),
        "name": d.get("name") or "",
        "text": f"{d.get('name') or ''} {d.get('subtitle') or ''} {desc}",
        "price": cur,
        "before": before if before and cur and before > cur + 0.5 else None,
        "url": d.get("url") or "",
        "available": not d.get("is_out_of_stock"),
    }


def load_dw(pages_per_cycle: int = 0) -> list[dict]:
    """Alam Al Ajhiza (devicesworld.sa). Its category pages load products with JavaScript as the
    visitor scrolls, and its search box only looks at names. So each category is opened in a
    headless browser and scrolled to the end, like a visitor, and the products the page loads are
    kept. Categories are refreshed oldest-first within a time budget, so no cycle is held up."""
    saved = DATA / "dw.json"
    store: dict = {"cats": {}}
    if saved.exists() and not OFFLINE:
        try:
            store = json.loads(saved.read_text())
        except (ValueError, json.JSONDecodeError):
            pass
    if "cats" not in store:
        store = {"cats": {}}
    if OFFLINE:
        return [i for i in parse_salla((FIX / "dw_search.html").read_text()) if i["price"]]
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        log("dw: playwright not installed - skipping devicesworld.sa")
        return [i for c in store["cats"].values() for i in c["items"]]

    t_end = time.time() + 110                       # never let this store hold up the 3-minute cycle
    order = sorted(DW_CATEGORIES, key=lambda c: store["cats"].get(c, {}).get("read_at", ""))
    refreshed = []
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        ctx = browser.new_context(user_agent=UA, locale="ar-SA", viewport={"width": 1280, "height": 900})
        for cat in order:
            if time.time() > t_end - 20:
                break
            seen: dict[str, dict] = {}

            def on_resp(r, seen=seen):
                if "api.salla.dev/store/v1/products" in r.url and r.request.method == "GET":
                    try:
                        for d in (r.json().get("data") or []):
                            it = dw_item(d)
                            if it["price"] and it["url"]:
                                seen[it["url"]] = it
                    except Exception:
                        pass

            page_ = ctx.new_page()
            page_.on("response", on_resp)
            try:
                page_.goto(f"{DW_BASE}{cat}", wait_until="domcontentloaded", timeout=30000)
                page_.wait_for_timeout(2500)
                last, still = -1, 0
                for _ in range(80):
                    if time.time() > t_end:
                        break
                    n = len(seen)
                    still = still + 1 if n == last else 0
                    if still >= 3:
                        break
                    last = n
                    page_.mouse.wheel(0, 5000)
                    more = page_.locator("salla-infinite-scroll button, .s-infinite-scroll-btn, button:has-text('المزيد')")
                    if more.count():
                        try:
                            more.first.click(timeout=2000)
                        except Exception:
                            pass
                    page_.wait_for_timeout(1200)
                complete = still >= 3
            except Exception as e:
                log(f"dw: {cat[-11:]} failed: {str(e)[:80]}")
                complete = False
            page_.close()
            if seen and (complete or len(seen) >= len(store["cats"].get(cat, {}).get("items", []))):
                store["cats"][cat] = {"read_at": NOW.isoformat(timespec="seconds"), "items": list(seen.values()),
                                      "complete": complete}
                refreshed.append(f"{cat.rsplit('/', 1)[-1]}:{len(seen)}")
        browser.close()
    items = {}
    for c in store["cats"].values():
        for i in c["items"]:
            items[i["url"]] = i
    oldest = min((c["read_at"] for c in store["cats"].values()), default="")
    log(f"dw: refreshed {len(refreshed)} categories ({', '.join(refreshed)}), catalogue {len(items)} products from "
        f"{len(store['cats'])}/{len(DW_CATEGORIES)} categories, oldest read {oldest[11:16]}")
    saved.write_text(json.dumps(store, ensure_ascii=False, separators=(",", ":")))
    return list(items.values())


# ---------------------------------------------------------------- matching
def best_hit(sku: str, hits: list[dict], by_text: bool = False) -> dict | None:
    target = norm(sku)
    found = []
    for h in hits:
        if not h.get("price"):
            continue
        kind = model_match(sku, h.get("model", ""))
        if not kind and by_text and len(target) >= 6 and target in norm(h.get("text", "")):
            # the model must appear as a whole code in the text, not inside a longer code
            tokens = re.findall(r"[A-Za-z0-9][A-Za-z0-9\-/.]*", h.get("text", ""))
            if any(norm(t) == target for t in tokens):
                kind = "exact"
        if kind:
            found.append((kind, h))
    if not found:
        return None
    found.sort(key=lambda x: (x[0] != "exact", x[1]["price"]))
    kind, h = found[0]
    return {"price": h["price"], "before": h.get("before"), "url": h.get("url"),
            "name": h.get("name"), "match": kind}


def search_store(store: str, skus: list[str], cache: dict, budget: int) -> dict[str, dict]:
    """Price models already matched at this store, plus up to `budget` models never searched
    (or unmatched and last checked over a week ago). budget < 0 = no limit."""
    url_t, parser, by_text = {
        "almanea": (ALMANEA_SEARCH, parse_almanea, False),
    }[store]
    c = Client(store)
    sc = cache.setdefault(store, {})
    matched, discover = [], []
    for sku in skus:
        prev = sc.get(sku)
        if prev and prev.get("found"):
            matched.append(sku)
        else:
            last = parse_date((prev or {}).get("checked"))
            if not last or (TODAY - last).days >= UNMATCHED_RECHECK_DAYS:
                discover.append(sku)
    todo = matched + (discover if budget < 0 else discover[:budget])
    results: dict[str, dict] = {}
    lock = threading.Lock()
    done = [0]

    def one(sku: str) -> None:
        if c.blocked:
            return
        if OFFLINE:
            fx = {"almanea": "almanea_search.html"}[store]
            text = (FIX / fx).read_text()
        else:
            r = c.get(url_t.format(q=requests.utils.quote(sku)))
            if r is None:
                return
            text = r.text
        hit = best_hit(sku, parser(text), by_text)
        with lock:
            sc[sku] = {"found": bool(hit), "checked": TODAY.isoformat()}
            if hit:
                results[sku] = hit
            done[0] += 1

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=c.workers) as ex:
        list(ex.map(one, todo))
    left = max(0, len(discover) - (len(discover) if budget < 0 else budget))
    log(f"{store}: priced {len(matched)} matched + searched {len(todo) - len(matched)} new in {time.time() - t0:.0f}s "
        f"-> {len(results)} matched, {left} still to search, http {c.statuses}")
    return results


# ---------------------------------------------------------------- main
def cycle(args) -> dict:
    """One full update: read Al Massa, competitors, match, write docs/data/*.json."""
    DATA.mkdir(parents=True, exist_ok=True)
    HIST.mkdir(parents=True, exist_ok=True)
    cache = json.loads(CACHE.read_text()) if CACHE.exists() and not OFFLINE else {}
    prev_latest = json.loads((DATA / "latest.json").read_text()) if (DATA / "latest.json").exists() else None

    massa = load_massa(prev_latest)
    models = [p["sku"] for p in massa if p["price"] and is_model(p["sku"])]
    if args.limit:
        models = models[: args.limit]

    with ThreadPoolExecutor(max_workers=3) as ex:
        f_t = ex.submit(load_tamkeen, args.tamkeen_pages)
        f_a = ex.submit(search_store, "almanea", models, cache, args.discover)
        dw_items = load_dw(args.dw_pages)      # headless browser: kept on the main thread
        tamkeen, almanea = f_t.result(), f_a.result()

    # Keep yesterday's competitor match when a store could not be reached today (marked stale)
    prev_rows = {r["sku"]: r for r in (prev_latest or {}).get("products", [])}

    dw_model_index: dict[str, list[dict]] = {}
    for i in dw_items:
        if i.get("model"):
            dw_model_index.setdefault(norm(i["model"])[:7], []).append(i)
    dw_texts = [(norm(i.get("text", "")), i) for i in dw_items]

    def dw_hit(sku: str) -> dict | None:
        hit = best_hit(sku, dw_model_index.get(norm(sku)[:7], []))
        if hit:
            return hit
        target = norm(sku)
        if len(target) < 6:
            return None
        cands = [i for t, i in dw_texts if target in t]
        return best_hit(sku, [dict(i, model="") for i in cands], by_text=True)

    tk_index: dict[str, list[dict]] = {}
    for t in tamkeen:
        tk_index.setdefault(norm(t["model"])[:7], []).append(t)

    rows = []
    for p in massa:
        comp = {}
        if is_model(p["sku"]):
            cands = tk_index.get(norm(p["sku"])[:7], [])
            hit = best_hit(p["sku"], cands)
            if hit:
                comp["tamkeen"] = hit
            if p["sku"] in almanea:
                comp["almanea"] = almanea[p["sku"]]
            hit = dw_hit(p["sku"])
            if hit:
                comp["dw"] = hit
        prev = prev_rows.get(p["sku"], {})
        for store in ("almanea",):
            if store not in comp and store in prev.get("comp", {}):
                ent = cache.get(store, {}).get(p["sku"], {})
                if ent.get("found") and ent.get("checked") != TODAY.isoformat():
                    old = dict(prev["comp"][store])
                    old["stale"] = True
                    comp[store] = old
        cheapest = min((v["price"] for v in comp.values() if v.get("price")), default=None)
        status, gap = "none", None
        if cheapest and p["price"]:
            gap = round((p["price"] - cheapest) / cheapest * 100, 1)
            status = "cheaper" if p["price"] < cheapest - 0.5 else ("equal" if abs(p["price"] - cheapest) <= 0.5 else "pricier")
        # Al Massa price change: kept on the row for 24 hours after it happens
        change, changed_at = prev.get("change"), prev.get("changed_at")
        if prev.get("price") and p["price"] and abs(prev["price"] - p["price"]) > 0.5:
            change, changed_at = round(p["price"] - prev["price"], 2), NOW.isoformat(timespec="seconds")
        if changed_at and (NOW - dt.datetime.fromisoformat(changed_at)).total_seconds() > 86400:
            change, changed_at = None, None
        # competitor price changes, same rule
        for store, v in comp.items():
            pv = prev.get("comp", {}).get(store, {})
            v["change"], v["changed_at"] = pv.get("change"), pv.get("changed_at")
            if pv.get("price") and v.get("price") and abs(pv["price"] - v["price"]) > 0.5:
                v["change"], v["changed_at"] = round(v["price"] - pv["price"], 2), NOW.isoformat(timespec="seconds")
            if v.get("changed_at") and (NOW - dt.datetime.fromisoformat(v["changed_at"])).total_seconds() > 86400:
                v["change"], v["changed_at"] = None, None
        rows.append({**p, "comp": comp, "cheapest": cheapest, "gap": gap, "status": status,
                     "change": change, "changed_at": changed_at})

    matched = [r for r in rows if r["comp"]]
    summary = {
        "products": len(rows),
        "with_price": sum(1 for r in rows if r["price"]),
        "matched": len(matched),
        "matched_by_store": {s: sum(1 for r in rows if s in r["comp"]) for s in ("almanea", "tamkeen", "dw")},
        "cheaper": sum(1 for r in rows if r["status"] == "cheaper"),
        "equal": sum(1 for r in rows if r["status"] == "equal"),
        "pricier": sum(1 for r in rows if r["status"] == "pricier"),
        "massa_price_changes": sum(1 for r in rows if r["change"]),
        "competitor_price_changes": sum(1 for r in rows for v in r["comp"].values() if v.get("change")),
        "competitor_catalogue": {"tamkeen": len(tamkeen), "dw": len(dw_items)},
    }
    out = {
        "generated_at": NOW.isoformat(timespec="seconds"),
        "cycle_seconds": round(time.time() - CYCLE_START),
        "summary": summary,
        "products": rows,
        "log": LOG,
    }
    if OFFLINE:
        (ROOT / "tests" / "offline_output.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
        log(json.dumps(summary, ensure_ascii=False))
        return out

    (DATA / "latest.json").write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")))
    CACHE.write_text(json.dumps(cache, ensure_ascii=False, separators=(",", ":")))
    hist = {r["sku"]: [r["price"]] + [r["comp"].get(s, {}).get("price") for s in ("almanea", "tamkeen", "dw")]
            for r in rows}
    (HIST / f"{TODAY.isoformat()}.json").write_text(json.dumps(hist, separators=(",", ":")))
    idx = sorted(p.stem for p in HIST.glob("*.json"))
    (DATA / "history_index.json").write_text(json.dumps(idx))
    log(json.dumps(summary, ensure_ascii=False))
    return out


def publish(branch: str) -> None:
    """Force-push docs/data to a one-commit branch that the page reads. One commit only,
    so updating every few minutes never makes the repository grow."""
    repo = os.environ.get("GITHUB_REPOSITORY")
    token = os.environ.get("GITHUB_TOKEN")
    if not (repo and token):
        log("publish skipped (no GITHUB_REPOSITORY / GITHUB_TOKEN)")
        return
    work = Path("/tmp/live-publish")
    shutil.rmtree(work, ignore_errors=True)
    shutil.copytree(DATA, work)
    url = f"https://x-access-token:{token}@github.com/{repo}.git"
    cmds = [["git", "init", "-q", "-b", branch], ["git", "add", "-A"],
            ["git", "-c", "user.name=price-bot", "-c", "user.email=price-bot@users.noreply.github.com",
             "commit", "-q", "-m", f"live {NOW.isoformat(timespec='seconds')}"],
            ["git", "push", "-q", "--force", url, f"{branch}:{branch}"]]
    for cmd in cmds:
        r = subprocess.run(cmd, cwd=work, capture_output=True, text=True)
        if r.returncode:
            log(f"publish failed at {cmd[1]}: {r.stderr.strip().replace(token, '***')[:300]}")
            return
    log(f"published to branch {branch}")


def main() -> None:
    global OFFLINE, NOW, TODAY, CYCLE_START
    ap = argparse.ArgumentParser()
    ap.add_argument("--offline", action="store_true")
    ap.add_argument("--limit", type=int, default=0, help="only use the first N models (testing)")
    ap.add_argument("--every", type=int, default=0, help="repeat every N seconds (0 = run once)")
    ap.add_argument("--minutes", type=float, default=345, help="with --every: keep running this many minutes")
    ap.add_argument("--discover", type=int, default=-1,
                    help="new models to search per cycle at Al Manea. -1 = all")
    ap.add_argument("--dw-pages", type=int, default=0, help="devicesworld.sa category pages to read per cycle (0 = all)")
    ap.add_argument("--tamkeen-pages", type=int, default=0, help="Tamkeen pages to refresh per cycle (0 = all)")
    ap.add_argument("--publish", default="", help="force-push results to this branch after each cycle")
    args = ap.parse_args()
    OFFLINE = args.offline

    end = time.time() + args.minutes * 60
    n = 0
    while True:
        CYCLE_START = time.time()
        NOW = dt.datetime.now(KSA)
        TODAY = NOW.date()
        LOG.clear()
        n += 1
        log(f"=== cycle {n} at {NOW:%Y-%m-%d %H:%M:%S} (Riyadh)")
        try:
            cycle(args)
            if args.publish and not OFFLINE:
                publish(args.publish)
        except SystemExit as e:
            log(f"cycle failed: {e}")
            if not args.every:
                raise
        except Exception:  # keep the tracker running whatever one cycle hits
            log("cycle failed:\n" + traceback.format_exc())
            if not args.every:
                raise
        log(f"cycle {n} took {time.time() - CYCLE_START:.0f}s")
        if not args.every or time.time() + args.every > end:
            break
        time.sleep(max(5, args.every - (time.time() - CYCLE_START)))


if __name__ == "__main__":
    main()

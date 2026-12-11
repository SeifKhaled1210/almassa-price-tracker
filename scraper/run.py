#!/usr/bin/env python3
"""
Al Massa Mall price tracker.

1. Reads every product published on almassamall.com (the site's own product feed).
2. Reads competitor prices:
     - Tamkeen      : full catalogue (paged API used by their website)
     - Al Manea     : search page per model number
     - WDE Stores   : search page per model number
3. Matches products by model number and writes docs/data/latest.json
   plus a daily price history (docs/data/history/YYYY-MM-DD.json).

Run:  python scraper/run.py            (live)
      python scraper/run.py --offline  (uses tests/fixtures, for testing)
"""
from __future__ import annotations

import argparse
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
WDE_SEARCH = "https://wdestores.com/ar/search?q={q}"

TAMKEEN_REFRESH_MIN = 60        # Tamkeen allows ~1 request/second, so its 138-page catalogue is re-read hourly
UNMATCHED_RECHECK_DAYS = 7      # a model not found at a store is searched again after 7 days
# Pace per store (seconds between requests, parallel requests). Tamkeen and WDE answer
# "429 too many requests" above about one request a second, Al Manea is fine at ~3/s.
PACE = {"massa": (0.5, 1), "almanea": (0.35, 4), "tamkeen": (1.0, 1), "wde": (1.6, 1)}

OFFLINE = False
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
                r = self.s.get(url, timeout=30, **kw)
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
        for attempt in range(5):
            r = c.get(f"{MASSA_FEED}&_v={int(time.time())}", headers={"Accept": "application/json,*/*",
                                                                     "Referer": "https://almassamall.com/"})
            if r is not None:
                try:
                    feed = r.json()
                    break
                except ValueError:
                    pass
            time.sleep(10 * (attempt + 1))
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


def load_tamkeen(mode: str = "full") -> list[dict]:
    """Tamkeen's whole catalogue. Re-read at most hourly; between reads the saved copy is used."""
    saved = DATA / "tamkeen.json"
    if not OFFLINE and mode == "quick" and saved.exists():
        try:
            old = json.loads(saved.read_text())
            age = (NOW - dt.datetime.fromisoformat(old["read_at"])).total_seconds() / 60
            if age < TAMKEEN_REFRESH_MIN and len(old["items"]) > 1000:
                log(f"Tamkeen: using catalogue read {age:.0f} min ago ({len(old['items'])} products)")
                return old["items"]
        except (KeyError, ValueError, json.JSONDecodeError):
            pass
    items: list[dict] = []
    if OFFLINE:
        j = json.loads((FIX / "tamkeen_p1.json").read_text())
        items = [tamkeen_item(q) for q in j["productData"]["products"]["data"]]
    else:
        c = Client("tamkeen")

        def page_items(page: int) -> tuple[list[dict], int]:
            r = c.get(TAMKEEN_API.format(page=page), headers={"Accept": "application/json"})
            if r is None:
                log(f"Tamkeen: page {page} failed")
                return [], 0
            prod = r.json()["productData"]["products"]
            return [tamkeen_item(q) for q in prod["data"]], int(prod.get("last_page") or 0)

        first, last = page_items(1)
        items += first
        failed = []
        for page in range(2, last + 1):
            got, _ = page_items(page)
            if got:
                items += got
            else:
                failed.append(page)
            if c.blocked:
                break
        if failed and not c.blocked:                      # one more slow pass for pages that failed
            time.sleep(10)
            for page in failed:
                got, _ = page_items(page)
                items += got
        log(f"Tamkeen: {len(items)} products from {last} pages ({c.errors} errors, http {c.statuses})")
        if len(items) > 1000:
            saved.write_text(json.dumps({"read_at": NOW.isoformat(timespec="seconds"),
                                         "items": [i for i in items if i["price"]]}, ensure_ascii=False, separators=(",", ":")))
    return [i for i in items if i["price"]]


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


# ---------------------------------------------------------------- WDE (Salla)
def parse_wde(text: str) -> list[dict]:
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
            "model": "",
            "name": htmllib.unescape(it.get("name", "")),
            "text": htmllib.unescape(it.get("name", "") + " " + it.get("description", "")),
            "price": cur,
            "before": before if before and cur and before > cur else None,
            "url": it.get("url", ""),
            "available": "InStock" in str(o.get("availability", "")),
        })
    return out


# ---------------------------------------------------------------- matching
def best_hit(sku: str, hits: list[dict], by_text: bool = False) -> dict | None:
    target = norm(sku)
    found = []
    for h in hits:
        if not h.get("price"):
            continue
        if by_text:
            if target and target in norm(h.get("text", "")):
                found.append(("exact", h))
        else:
            kind = model_match(sku, h.get("model", ""))
            if kind:
                found.append((kind, h))
    if not found:
        return None
    found.sort(key=lambda x: (x[0] != "exact", x[1]["price"]))
    kind, h = found[0]
    return {"price": h["price"], "before": h.get("before"), "url": h.get("url"),
            "name": h.get("name"), "match": kind}


def search_store(store: str, skus: list[str], cache: dict, mode: str) -> dict[str, dict]:
    """Search one store for each model number.

    quick: only models already matched at this store (fast, every few minutes).
    full : also models never searched, and unmatched models not checked for 7 days (daily).
    """
    url_t, parser, by_text = {
        "almanea": (ALMANEA_SEARCH, parse_almanea, False),
        "wde": (WDE_SEARCH, parse_wde, True),
    }[store]
    c = Client(store)
    sc = cache.setdefault(store, {})
    todo = []
    for sku in skus:
        prev = sc.get(sku)
        if prev and prev.get("found"):
            todo.append(sku)
        elif mode == "full":
            last = parse_date((prev or {}).get("checked"))
            if not last or (TODAY - last).days >= UNMATCHED_RECHECK_DAYS:
                todo.append(sku)
    results: dict[str, dict] = {}
    lock = threading.Lock()
    done = [0]

    def one(sku: str) -> None:
        if c.blocked:
            return
        if OFFLINE:
            fx = {"almanea": "almanea_search.html", "wde": "wde_search.html"}[store]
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
            if done[0] % 200 == 0:
                log(f"  {store}: {done[0]}/{len(todo)} checked, {len(results)} matched")

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=c.workers) as ex:
        list(ex.map(one, todo))
    log(f"{store} ({mode}): searched {done[0]} of {len(todo)} in {time.time() - t0:.0f}s, matched {len(results)}, "
        f"errors {c.errors}, http {c.statuses}")
    return results


# ---------------------------------------------------------------- main
def main() -> None:
    global OFFLINE
    ap = argparse.ArgumentParser()
    ap.add_argument("--offline", action="store_true")
    ap.add_argument("--limit", type=int, default=0, help="only search the first N models (testing)")
    ap.add_argument("--mode", choices=["quick", "full"], default="full",
                    help="quick = Al Massa + Tamkeen + re-check matched models; full = also search for new matches")
    args = ap.parse_args()
    OFFLINE = args.offline

    DATA.mkdir(parents=True, exist_ok=True)
    HIST.mkdir(parents=True, exist_ok=True)
    cache = json.loads(CACHE.read_text()) if CACHE.exists() and not OFFLINE else {}
    prev_latest = json.loads((DATA / "latest.json").read_text()) if (DATA / "latest.json").exists() else None

    massa = load_massa(prev_latest)
    models = [p["sku"] for p in massa if p["price"] and is_model(p["sku"])]
    if args.limit:
        models = models[: args.limit]

    with ThreadPoolExecutor(max_workers=3) as ex:
        f_t = ex.submit(load_tamkeen, args.mode)
        mode = "full" if not cache else args.mode
        f_a = ex.submit(search_store, "almanea", models, cache, mode)
        f_w = ex.submit(search_store, "wde", models, cache, mode)
        tamkeen, almanea, wde = f_t.result(), f_a.result(), f_w.result()

    # Keep yesterday's competitor match when a store could not be reached today (marked stale)
    prev_rows = {r["sku"]: r for r in (prev_latest or {}).get("products", [])}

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
            if p["sku"] in wde:
                comp["wde"] = wde[p["sku"]]
        prev = prev_rows.get(p["sku"], {})
        for store in ("almanea", "wde"):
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
        change = None
        if prev.get("price") and p["price"] and abs(prev["price"] - p["price"]) > 0.5:
            change = round(p["price"] - prev["price"], 2)
        rows.append({**p, "comp": comp, "cheapest": cheapest, "gap": gap, "status": status, "change": change})

    matched = [r for r in rows if r["comp"]]
    summary = {
        "products": len(rows),
        "with_price": sum(1 for r in rows if r["price"]),
        "matched": len(matched),
        "matched_by_store": {s: sum(1 for r in rows if s in r["comp"]) for s in ("almanea", "tamkeen", "wde")},
        "cheaper": sum(1 for r in rows if r["status"] == "cheaper"),
        "equal": sum(1 for r in rows if r["status"] == "equal"),
        "pricier": sum(1 for r in rows if r["status"] == "pricier"),
        "massa_price_changes": sum(1 for r in rows if r["change"]),
        "competitor_catalogue": {"tamkeen": len(tamkeen)},
    }
    out = {
        "generated_at": NOW.isoformat(timespec="seconds"),
        "mode": mode,
        "summary": summary,
        "products": rows,
        "log": LOG,
    }
    if OFFLINE:
        (ROOT / "tests" / "offline_output.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
        log(json.dumps(summary, ensure_ascii=False))
        return

    (DATA / "latest.json").write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")))
    CACHE.write_text(json.dumps(cache, ensure_ascii=False, separators=(",", ":")))
    hist = {r["sku"]: [r["price"]] + [r["comp"].get(s, {}).get("price") for s in ("almanea", "tamkeen", "wde")]
            for r in rows}
    (HIST / f"{TODAY.isoformat()}.json").write_text(json.dumps(hist, separators=(",", ":")))
    idx = sorted(p.stem for p in HIST.glob("*.json"))
    (DATA / "history_index.json").write_text(json.dumps(idx))
    log(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()

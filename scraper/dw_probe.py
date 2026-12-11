"""One-off check: open one devicesworld.sa category page in a headless browser and report what loads."""
import json, re, sys, time
from playwright.sync_api import sync_playwright

URL = "https://devicesworld.sa/%D8%A7%D8%AC%D9%87%D8%B2%D8%A9-%D8%A7%D9%84%D8%AA%D9%83%D9%8A%D9%8A%D9%81/c888038146?page=1"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36")
with sync_playwright() as pw:
    b = pw.chromium.launch()
    p = b.new_context(user_agent=UA, locale="ar-SA").new_page()
    reqs = []
    p.on("response", lambda r: reqs.append((r.status, r.url[:110])) if ("salla" in r.url and "/products" in r.url) or "challenge" in r.url else None)
    t0 = time.time()
    p.goto(URL, wait_until="domcontentloaded", timeout=30000)
    for sec in (3, 8, 15):
        p.wait_for_timeout(max(0, sec * 1000 - int((time.time() - t0) * 1000)))
        h = p.content()
        print(f"t={sec}s len={len(h)} title={p.title()[:50]!r} schema={'salla-product-schema-script' in h} "
              f"cards={h.count('s-product-card-entry')} prices={len(re.findall(r'sicon-sar', h))}", flush=True)
    print("product/challenge requests:", reqs[:10])
    b.close()

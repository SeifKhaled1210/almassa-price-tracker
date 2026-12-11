"""One-off check: open a devicesworld.sa category, scroll like a visitor, and report what the page loads."""
import json, time
from playwright.sync_api import sync_playwright

URL = "https://devicesworld.sa/%D8%A7%D8%AC%D9%87%D8%B2%D8%A9-%D8%A7%D9%84%D8%AA%D9%83%D9%8A%D9%8A%D9%81/c888038146"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36")
with sync_playwright() as pw:
    b = pw.chromium.launch()
    p = b.new_context(user_agent=UA, locale="ar-SA", viewport={"width": 1280, "height": 900}).new_page()
    got = []
    def on_resp(r):
        if "api.salla.dev/store/v1/products" in r.url and r.request.method == "GET":
            try:
                j = r.json()
                got.append((r.url[-90:], len(j.get("data") or []), j.get("cursor")))
                if len(got) == 1 and j.get("data"):
                    d = j["data"][0]
                    print("first product keys:", sorted(d.keys()))
                    print("sample:", json.dumps({k: d.get(k) for k in ("id", "sku", "name", "price", "sale_price", "regular_price", "url", "mpn", "gtin")}, ensure_ascii=False)[:600])
            except Exception as e:
                got.append((r.url[-90:], "err", str(e)[:60]))
    p.on("response", on_resp)
    p.goto(URL, wait_until="domcontentloaded", timeout=30000)
    p.wait_for_timeout(3000)
    last = -1
    for i in range(40):
        cards = p.locator(".s-product-card-entry").count()
        if cards == last and i > 2:
            break
        last = cards
        p.mouse.wheel(0, 4000)
        btn = p.locator("salla-infinite-scroll button, .s-infinite-scroll-btn, button:has-text('المزيد')")
        if btn.count():
            try: btn.first.click(timeout=2000)
            except Exception: pass
        p.wait_for_timeout(1200)
    print("cards after scrolling:", p.locator(".s-product-card-entry").count())
    print("product API responses:", got[:12], "total", len(got))
    b.close()

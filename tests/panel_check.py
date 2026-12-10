import os
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

target = Path(sys.argv[1])
with sync_playwright() as playwright:
    browser = playwright.chromium.launch()
    page = browser.new_page(viewport={"width": 1240, "height": 900})
    failures = []
    page.on("pageerror", lambda error: failures.append(str(error)))
    page.goto(os.environ.get("CLUSTER_PANEL_URL", "http://127.0.0.1:18100"), wait_until="networkidle")
    page.get_by_text("На связи ·", exact=False).wait_for()
    page.get_by_role("button", name="Отправить запросы").click()
    page.get_by_text("запросов 6", exact=False).wait_for()
    assert page.locator("#route li").count() == 6
    assert not failures, failures
    page.screenshot(path=str(target))
    page.set_viewport_size({"width": 375, "height": 800})
    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
    browser.close()
    print("PASS browser panel, request trace and mobile layout", flush=True)

# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.66.1"]
# ///
"""Retake the README screenshots from the running app.

Run from the repository root after building the client and release server. Two
demo players (fictional data) claim provinces and leave one transfer pending.
"""
import shutil

from browser import selected, services
from playwright.sync_api import expect, sync_playwright


def claim(page, first, count):
    """Expand into `first`, then into the lowest-numbered legal provinces."""
    done = 0
    # A province becomes legal once a neighbour is owned, so go round twice more.
    for region in [first, *(r for _ in range(3) for r in range(16))]:
        if done == count:
            break
        selected(page, region)
        button = page.locator(f'[data-action="expand"][data-id="{region}"]')
        if button.count() == 0 or not button.is_enabled():
            continue
        before = page.inner_text("#version-chip")
        button.click()
        expect(page.locator("#version-chip")).not_to_have_text(before)
        done += 1
    assert done == count, (first, done)


if __name__ == "__main__":
    with sync_playwright() as pw, services(True) as url:
        browser = pw.chromium.launch(executable_path=shutil.which("brave"))
        a = browser.new_page(viewport={"width": 1440, "height": 900})
        b = browser.new_page(viewport={"width": 390, "height": 844})
        for page, player in ((a, 1), (b, 2)):
            page.goto(f"{url}&role=player&id={player}")
            expect(page.locator(".region")).to_have_count(16)
        claim(a, 4, 4)
        claim(b, 11, 3)
        a.click("[data-action=upgrade]")
        a.fill("#transfer-amount", "120")
        a.locator("[data-action=propose]").press("Enter")
        expect(b.locator("[data-action=accept]")).to_be_visible()
        expect(a.locator("[data-action=withdraw]")).to_be_visible()
        for page, name in ((a, "desktop"), (b, "mobile")):
            page.evaluate("document.fonts.ready")
            page.evaluate("scrollTo(0, 0)")
            page.screenshot(path=f"docs/media/atlas-{name}.png")
        browser.close()

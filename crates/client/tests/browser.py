# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.66.1"]
# ///
"""Run from the repository root after building the client and release server."""
import os
import re
import shutil
import subprocess
from contextlib import contextmanager
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

from playwright.sync_api import expect, sync_playwright


class Handler(SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


@contextmanager
def services(demo):
    handler = partial(Handler, directory="crates/client/web")
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as http:
        origin = f"http://127.0.0.1:{http.server_port}"
        Thread(target=http.serve_forever, daemon=True).start()
        env = dict(os.environ, FORMICARIUM_ORIGINS=origin)
        env.pop("FORMICARIUM_DATABASE_URL", None)
        args = ["target/release/server", "--addr", "127.0.0.1:0"]
        if demo:
            args.append("--demo")
        with subprocess.Popen(args, stdout=subprocess.PIPE, env=env, text=True) as server:
            try:
                address = server.stdout.readline().strip().split()[-1]
                yield f"{origin}/?server={address}"
            finally:
                server.terminate()
                http.shutdown()


def selected(page, region):
    item = page.locator(f'.region[data-id="{region}"]')
    item.focus()
    page.keyboard.press("Enter")
    expect(item).to_have_attribute("aria-pressed", "true")
    expect(item).to_be_focused()


def demo_journey(browser, url):
    pages = [browser.new_page(viewport={"width": w, "height": 900}) for w in (1440, 390, 1440)]
    a, b, observer = pages
    # Delay exactly one outbound command until the competing command commits.
    held = []
    sockets = []

    def intercept(route):
        upstream = route.connect_to_server()
        sockets.append(upstream)
        upstream.on_message(route.send)
        route.on_message(lambda data: held.append((upstream, data)) if not held else upstream.send(data))

    b.route_web_socket("**/ws?**", intercept)
    for page, role in zip(pages, ("player&id=1", "player&id=2", "spectator")):
        page.goto(url + "&role=" + role)
        expect(page.locator(".region")).to_have_count(16)
        selected(page, 4)
        assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    # On a phone every panel is as wide as the map.
    widths = b.evaluate("[...document.querySelectorAll('.map-card,.side>section,.ledger-card')]"
                        ".map(e => Math.round(e.getBoundingClientRect().width))")
    assert len(widths) == 5 and len(set(widths)) == 1, widths
    expect(observer.locator('[data-action="expand"]')).to_have_count(0)
    b.locator('[data-action="expand"]').click()
    expect(b.locator(".region.pending")).to_have_count(1)
    a.locator('[data-action="expand"]').click()
    expect(a.locator("#version-chip")).to_have_text("versão 1")
    held[0][0].send(held[0][1])
    expect(b.locator(".command-error")).to_contain_text("conflict")
    for p in pages:
        expect(p.locator(".owner-badge")).to_contain_text("Norte")
    b.locator('[data-action="dismiss"]').click()
    sockets[0].close()
    expect(b.locator("#map-host.stale")).to_be_visible()
    selected(a, 0)
    a.locator('[data-action="expand"]').click()
    expect(b.locator("#event-note")).to_contain_text("Reconectado")
    expect(b.locator("#version-chip")).to_have_text("versão 2")
    expect(b.locator('.region[data-id="0"]')).to_have_attribute("aria-label", re.compile("Norte"))
    print("PASS keyboard, small viewport, synchronized ownership, conflict, missed update recovery")
    for page in pages:
        page.close()


def private_journey(browser, url):
    host = browser.new_page(viewport={"width": 390, "height": 844})
    host.goto(url + "&lobby")
    host.fill("#create-room-name", "delta")
    host.click("#create-room-form button")
    expect(host.locator("#active-room")).to_have_text("delta")
    members = []
    for role in ("1", "2", "spectator"):
        host.select_option("#invite-player", role)
        with host.expect_response("**/invite"):
            host.click("#invite-submit")
        host.wait_for_function("old => document.querySelector('#invite-value').textContent !== old",
                               arg=locals().get("code", ""))
        code = host.inner_text("#invite-value")
        assert host.evaluate("document.documentElement.scrollWidth <= innerWidth")
        p = browser.new_page(viewport={"width": 390 if role == "2" else 1440, "height": 900})
        p.goto(url + "&lobby")
        p.fill("#join-invite", code)
        p.click("#join-form button")
        p.click("#open-atlas")
        expect(p.locator(".region")).to_have_count(16)
        assert code not in p.url
        members.append(p)
    a, b, spectator = members
    expect(spectator.locator("#transfer-amount,[data-action=upgrade]")).to_have_count(0)
    a.click("[data-action=upgrade]")
    expect(a.locator("[data-economy=wood]")).to_have_text("10")
    expect(b.locator("[data-economy=wood]")).to_have_text("20")
    for i, action in enumerate(["accept", "reject", "withdraw"], 1):
        a.fill("#transfer-amount", "123")
        a.locator("[data-action=propose]").press("Enter")
        expect(b.locator("[data-action=accept]")).to_be_visible()
        expect(spectator.locator("[data-action=accept]")).to_have_count(0)
        expect(a.locator("[data-action=withdraw]")).to_be_visible()
        (a if action == "withdraw" else b).click(f"[data-action={action}]")
        for p in members:
            expect(p.locator("#version-chip")).to_have_text(f"versão {1+i*2}")
            assert p.evaluate("document.documentElement.scrollWidth <= innerWidth")
        expect(a.locator("#resources")).to_contain_text("4877")
        expect(b.locator("#resources")).to_contain_text("4623")
        expect(spectator.locator("#resources")).not_to_contain_text("4877")
    b.reload()
    expect(b.locator("#resources")).to_contain_text("4623")
    host.click("#revoke-all")
    for p in members:
        expect(p.locator("#map-host.stale")).to_be_visible()
    print("PASS lobby, invites, upgrades, accept, reject, withdraw, spectator privacy, refresh and revocation")


if __name__ == "__main__":
    with sync_playwright() as pw:
        browser = pw.chromium.launch(executable_path=shutil.which("brave"))
        with services(True) as url:
            demo_journey(browser, url)
        with services(False) as url:
            private_journey(browser, url)
        browser.close()

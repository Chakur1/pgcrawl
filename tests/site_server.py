"""A fake web: many hosts on loopback addresses, served by one process.

Every 127.x.y.z address reaches this machine on Linux, so each one can play a
different site. The server records who asked for what and when.
"""

import time
from collections import defaultdict

from aiohttp import web


class Site:
    def __init__(self, pages=20, robots="", crash_first=0, mesh=False):
        self.pages, self.robots = pages, robots
        self.crash_first, self.mesh = crash_first, mesh
        self.hits = defaultdict(list)  # (host, path) -> arrival times

    async def handle(self, request):
        host, path = request.host, request.path
        if path == "/robots.txt":
            return web.Response(text=self.robots) if self.robots else web.Response(status=404)
        self.hits[host, path].append(time.monotonic())
        if path == "/flaky" and len(self.hits[host, path]) <= self.crash_first:
            return web.Response(status=503)
        if path == "/moved":
            return web.Response(status=301, headers={"Location": "/p/0"})
        if path in ("/", "/flaky", "/private/x"):
            return self.html(host, 0)
        if path.startswith("/p/") and int(path[3:]) < self.pages:
            return self.html(host, int(path[3:]))
        return web.Response(status=404)

    def html(self, host, n):
        # A binary tree plus a link back home, so every page is reachable and
        # most links are duplicates, as on a real site.
        # In a mesh every page links to every other, like a site-wide menu.
        targets = range(self.pages) if self.mesh else (2 * n + 1, 2 * n + 2)
        links = "".join(f'<a href="/p/{c}">{c}</a>' for c in targets if c < self.pages)
        body = (f"<title>Page {n} of {host}</title><a href='/'>home</a>{links}"
                f"<img src='/img/{n}.png'><p>{'lorem ipsum ' * 200}</p>")
        return web.Response(text=body, content_type="text/html")

    async def start(self, port=0):
        app = web.Application()
        app.router.add_get("/{tail:.*}", self.handle)
        self.runner = web.AppRunner(app, access_log=None)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "0.0.0.0", port, backlog=1024)
        await site.start()
        self.port = site._server.sockets[0].getsockname()[1]

    async def stop(self):
        await self.runner.cleanup()

    def host(self, i):
        return f"127.0.{i // 250}.{i % 250 + 1}:{self.port}"

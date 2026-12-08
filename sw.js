// GreenHouse remote access: Service Worker (task
// docs/tasks/2026-11-26-mqtt-remote-access).
//
// - Loader shell (this folder): cache first, refreshed in the background, so
//   the app starts without network.
// - app/*: the box's dashboard, downloaded through the broker by the loader
//   into the "gh-ui" cache. app/index.html gets the shim injected as its first
//   script, and its /api/bootstrap.js (absolute, outside our scope) is
//   rewritten to app/bootstrap.js (last retained copy, cached by the loader
//   and the shim).
const SHELL_CACHE = 'gh-shell-v7';
const UI_CACHE = 'gh-ui';
const SHELL = ['./', 'index.html', 'gh-remote.js', 'manifest.webmanifest',
    'css/theme-system.css', 'fonts/sora-latin.woff2',
    'icon.svg', 'icon-192.png', 'icon-512.png', 'icon-maskable-512.png', 'apple-touch-icon.png'];

let replacedShell = false;

const scopeUrl = new URL('./', self.location.href);
const appBase = new URL('app/', scopeUrl).href;

self.addEventListener('install', (event) => {
    event.waitUntil(caches.open(SHELL_CACHE)
        .then((cache) => cache.addAll(SHELL.map((path) => new Request(path, { cache: 'reload' }))))
        .then(() => self.skipWaiting()));
});

self.addEventListener('activate', (event) => {
    event.waitUntil(caches.keys()
        .then((keys) => keys.filter((key) => key.startsWith('gh-shell-') && key !== SHELL_CACHE))
        .then((keys) => {
            replacedShell = keys.length > 0;
            return Promise.all(keys.map((key) => caches.delete(key)));
        })
        .then(() => self.clients.claim())
        .then(() => { showFreshLoader(); }));
});

// The loader page on screen came from the previous shell (cache first): show
// the new one at once instead of on the next start. The dashboard (app/) is
// left alone, and so is the very first visit (no previous shell). Not part of
// the activation: the new page load waits for the activation to end.
async function showFreshLoader() {
    if (!replacedShell) {
        return;
    }
    const windows = await self.clients.matchAll({ type: 'window' });
    await Promise.all(windows
        .filter((client) => client.url.startsWith(scopeUrl.href) && !client.url.startsWith(appBase))
        .map((client) => client.navigate(client.url).catch(() => null)));
}

async function serveAppIndex() {
    const cache = await caches.open(UI_CACHE);
    const cached = await cache.match(`${appBase}index.html`);
    if (!cached) {
        return Response.redirect(scopeUrl.href, 302);
    }
    let html = await cached.text();
    html = html.replace(/<head([^>]*)>/i, '<head$1><script src="../gh-remote.js"></script>');
    html = html.replace(/src="\/api\/bootstrap\.js"/, 'src="bootstrap.js"');
    return new Response(html, {
        headers: { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' }
    });
}

async function serveApp(url) {
    const path = url.pathname.endsWith('/') ? `${url.pathname}index.html` : url.pathname;
    const key = new URL(path, url.origin).href;
    if (key === `${appBase}index.html`) {
        return serveAppIndex();
    }
    const cache = await caches.open(UI_CACHE);
    const cached = await cache.match(key);
    if (cached) {
        return cached;
    }
    if (key === `${appBase}bootstrap.js`) {
        // Nothing retained yet: the dashboard falls back to its own defaults.
        return new Response('', { headers: { 'Content-Type': 'application/javascript' } });
    }
    return new Response('', { status: 404 });
}

async function serveShell(request) {
    const cache = await caches.open(SHELL_CACHE);
    const cached = await cache.match(request, { ignoreSearch: true });
    const refresh = fetch(request).then((response) => {
        if (response && response.ok) {
            cache.put(request, response.clone());
        }
        return response;
    }).catch(() => null);
    if (cached) {
        return cached;
    }
    const fresh = await refresh;
    return fresh || new Response('', { status: 504 });
}

self.addEventListener('fetch', (event) => {
    const request = event.request;
    if (request.method !== 'GET') {
        return;
    }
    const url = new URL(request.url);
    if (url.origin !== scopeUrl.origin || !url.href.startsWith(scopeUrl.href)) {
        return;
    }
    if (url.href.startsWith(appBase)) {
        event.respondWith(serveApp(url));
        return;
    }
    event.respondWith(serveShell(request));
});

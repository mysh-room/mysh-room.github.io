// GreenHouse remote access: MQTT-over-WebSocket client, UI sync and the
// dashboard shim (task docs/tasks/2026-11-26-mqtt-remote-access).
//
// Loaded in two places:
//  - the loader page (index.html): GhRemote.loader.* downloads the box's UI
//    from retained topics into Cache Storage;
//  - the cached dashboard (app/index.html, injected by sw.js as the first
//    script): installs the shim before any dashboard script runs, so
//    fetch('/api/...') and new WebSocket('ws://...:81/') go through the broker.
//
// Topic contract v1 (prefix P = gh/<box id>): see include/RemoteLink.h.
(function (root) {
    'use strict';

    const CONFIG_KEY = 'ghRemoteCfg';
    const UI_KEY = 'ghRemoteUi';
    const THEME_KEY = 'ghRemoteTheme';
    const UI_CACHE = 'gh-ui';
    const KEEPALIVE_S = 30;
    const REQUEST_TIMEOUT_MS = 20000;
    const STATUS_STALE_MS = 40000;
    const STATUS_WAIT_MS = 3500;
    const BOOTSTRAP_WAIT_MS = 1500;
    const UI_TRY_KEY = 'ghUiTry';      // sessionStorage {build, at}
    const UI_RETRY_MS = 10 * 60000;    // the same new build is tried again
    const UI_QUIET_MS = 10000;         // no refresh right after user input

    // ------------------------------------------------------------ codec

    const encoder = typeof TextEncoder !== 'undefined' ? new TextEncoder() : null;
    const decoder = typeof TextDecoder !== 'undefined' ? new TextDecoder() : null;

    function utf8(text) {
        return encoder.encode(String(text));
    }

    function concat(parts) {
        let total = 0;
        parts.forEach((part) => { total += part.length; });
        const out = new Uint8Array(total);
        let offset = 0;
        parts.forEach((part) => {
            out.set(part, offset);
            offset += part.length;
        });
        return out;
    }

    function encodeLength(length) {
        const bytes = [];
        do {
            let digit = length % 128;
            length = Math.floor(length / 128);
            if (length > 0) {
                digit |= 0x80;
            }
            bytes.push(digit);
        } while (length > 0);
        return Uint8Array.from(bytes);
    }

    function lengthPrefixed(bytes) {
        return concat([Uint8Array.of((bytes.length >> 8) & 0xff, bytes.length & 0xff), bytes]);
    }

    function packet(type, flags, body) {
        return concat([Uint8Array.of((type << 4) | flags), encodeLength(body.length), body]);
    }

    function encodeConnect(clientId, username, password, keepalive) {
        let flags = 0x02;  // clean session
        const payload = [lengthPrefixed(utf8(clientId))];
        if (username) {
            flags |= 0x80;
            payload.push(lengthPrefixed(utf8(username)));
            if (password) {
                flags |= 0x40;
                payload.push(lengthPrefixed(utf8(password)));
            }
        }
        const header = concat([
            lengthPrefixed(utf8('MQTT')),
            Uint8Array.of(4, flags, (keepalive >> 8) & 0xff, keepalive & 0xff)
        ]);
        return packet(1, 0, concat([header].concat(payload)));
    }

    function encodeSubscribe(packetId, topics) {
        const parts = [Uint8Array.of((packetId >> 8) & 0xff, packetId & 0xff)];
        topics.forEach((topic) => {
            parts.push(lengthPrefixed(utf8(topic)));
            parts.push(Uint8Array.of(0));
        });
        return packet(8, 2, concat(parts));
    }

    function encodePublish(topic, payload, retain) {
        const body = typeof payload === 'string' ? utf8(payload) : payload;
        return packet(3, retain ? 1 : 0, concat([lengthPrefixed(utf8(topic)), body]));
    }

    // Splits a byte stream into packets. Returns {packets, rest}.
    function decodePackets(buffer) {
        const packets = [];
        let offset = 0;
        while (offset + 2 <= buffer.length) {
            let multiplier = 1;
            let length = 0;
            let index = offset + 1;
            let complete = false;
            for (let i = 0; i < 4 && index < buffer.length; i += 1) {
                const digit = buffer[index++];
                length += (digit & 0x7f) * multiplier;
                multiplier *= 128;
                if ((digit & 0x80) === 0) {
                    complete = true;
                    break;
                }
            }
            if (!complete || index + length > buffer.length) {
                break;
            }
            const first = buffer[offset];
            packets.push({ type: first >> 4, flags: first & 0x0f, body: buffer.subarray(index, index + length) });
            offset = index + length;
        }
        return { packets, rest: buffer.subarray(offset) };
    }

    function parsePublish(pkt) {
        const body = pkt.body;
        const topicLength = (body[0] << 8) | body[1];
        const topic = decoder.decode(body.subarray(2, 2 + topicLength));
        let offset = 2 + topicLength;
        if (((pkt.flags >> 1) & 3) > 0) {
            offset += 2;  // packet id (we subscribe with QoS 0, kept for safety)
        }
        return { topic, payload: body.subarray(offset), retain: (pkt.flags & 1) === 1 };
    }

    // Response frame: "<header json>\n<body bytes>".
    function parseFrame(bytes) {
        const newline = bytes.indexOf(10);
        if (newline < 0) {
            return null;
        }
        try {
            const header = JSON.parse(decoder.decode(bytes.subarray(0, newline)));
            return { header, body: bytes.subarray(newline + 1) };
        } catch (error) {
            return null;
        }
    }

    // ------------------------------------------------------------ client

    class MqttClient {
        constructor(NativeSocket) {
            this.NativeSocket = NativeSocket || root.WebSocket;
            this.socket = null;
            this.buffer = new Uint8Array(0);
            this.packetId = 1;
            this.pingTimer = null;
            this.onMessage = null;
            this.onClose = null;
            this.connected = false;
        }

        // Resolves on CONNACK 0; rejects with error.code = 'auth' / 'refused' /
        // 'network'.
        connect(url, clientId, username, password) {
            return new Promise((resolve, reject) => {
                let settled = false;
                const fail = (code) => {
                    if (!settled) {
                        settled = true;
                        const error = new Error(code);
                        error.code = code;
                        reject(error);
                    }
                };
                let socket;
                try {
                    socket = new this.NativeSocket(url, ['mqtt']);
                } catch (error) {
                    fail('network');
                    return;
                }
                socket.binaryType = 'arraybuffer';
                this.socket = socket;
                const timer = setTimeout(() => {
                    fail('network');
                    try { socket.close(); } catch (error) { /* closed */ }
                }, 10000);
                socket.onopen = () => {
                    socket.send(encodeConnect(clientId, username, password, KEEPALIVE_S));
                };
                socket.onmessage = (event) => {
                    const chunk = new Uint8Array(event.data);
                    const merged = this.buffer.length ? concat([this.buffer, chunk]) : chunk;
                    const { packets, rest } = decodePackets(merged);
                    this.buffer = rest.length ? rest.slice() : new Uint8Array(0);
                    packets.forEach((pkt) => {
                        if (pkt.type === 2) {  // CONNACK
                            clearTimeout(timer);
                            const rc = pkt.body[1];
                            if (rc === 0) {
                                this.connected = true;
                                settled = true;
                                this.startPing();
                                resolve();
                            } else {
                                fail(rc === 4 || rc === 5 ? 'auth' : 'refused');
                                try { socket.close(); } catch (error) { /* closed */ }
                            }
                        } else if (pkt.type === 3 && this.onMessage) {
                            const message = parsePublish(pkt);
                            this.onMessage(message.topic, message.payload, message.retain);
                        }
                    });
                };
                socket.onerror = () => fail('network');
                socket.onclose = () => {
                    clearTimeout(timer);
                    const wasConnected = this.connected;
                    this.connected = false;
                    this.stopPing();
                    fail('network');
                    if (wasConnected && this.onClose) {
                        this.onClose();
                    }
                };
            });
        }

        startPing() {
            this.stopPing();
            this.pingTimer = setInterval(() => this.send(Uint8Array.of(0xc0, 0)), (KEEPALIVE_S * 1000) / 2);
        }

        stopPing() {
            if (this.pingTimer) {
                clearInterval(this.pingTimer);
                this.pingTimer = null;
            }
        }

        send(bytes) {
            if (this.socket && this.connected) {
                this.socket.send(bytes);
                return true;
            }
            return false;
        }

        subscribe(topics) {
            this.packetId = (this.packetId % 65535) + 1;
            return this.send(encodeSubscribe(this.packetId, Array.isArray(topics) ? topics : [topics]));
        }

        publish(topic, payload, retain = false) {
            return this.send(encodePublish(topic, payload, retain));
        }

        close() {
            this.stopPing();
            if (this.socket) {
                try {
                    if (this.connected) {
                        this.socket.send(Uint8Array.of(0xe0, 0));
                    }
                    this.socket.close();
                } catch (error) {
                    /* already closed */
                }
            }
            this.connected = false;
        }
    }

    // ------------------------------------------------------------ config

    function loadConfig() {
        try {
            const cfg = JSON.parse(root.localStorage.getItem(CONFIG_KEY) || 'null');
            return cfg && cfg.h && cfg.p && cfg.id ? cfg : null;
        } catch (error) {
            return null;
        }
    }

    function saveConfig(cfg) {
        root.localStorage.setItem(CONFIG_KEY, JSON.stringify(cfg));
    }

    function forgetConfig() {
        root.localStorage.removeItem(CONFIG_KEY);
        root.localStorage.removeItem(UI_KEY);
        root.localStorage.removeItem(THEME_KEY);
    }

    // Everything kept for a box: link, theme, its UI and bootstrap. A link to
    // another box must not open in the previous box's theme.
    async function forgetBox() {
        forgetConfig();
        if (typeof caches !== 'undefined') {
            await caches.delete(UI_CACHE);
        }
    }

    // "#cfg=<base64url JSON>" from the box link.
    function configFromHash(hash) {
        const match = /(?:^#|&)cfg=([A-Za-z0-9_-]+)/.exec(hash || '');
        if (!match) {
            return null;
        }
        try {
            let b64 = match[1].replace(/-/g, '+').replace(/_/g, '/');
            while (b64.length % 4) {
                b64 += '=';
            }
            const binary = atob(b64);
            const bytes = Uint8Array.from(binary, (c) => c.charCodeAt(0));
            const cfg = JSON.parse(decoder.decode(bytes));
            if (!cfg || cfg.v !== 1 || !cfg.h || !cfg.p || !/^GH-[0-9A-F]{6}$/.test(cfg.id)) {
                return null;
            }
            return { h: String(cfg.h), p: Number(cfg.p), u: String(cfg.u || ''), w: String(cfg.w || ''), id: cfg.id };
        } catch (error) {
            return null;
        }
    }

    function brokerUrl(cfg) {
        return `wss://${cfg.h}:${cfg.p}${cfg.path || '/mqtt'}`;
    }

    function randomId(length) {
        const alphabet = '0123456789abcdefghijklmnopqrstuvwxyz';
        const bytes = new Uint8Array(length);
        root.crypto.getRandomValues(bytes);
        return Array.from(bytes, (b) => alphabet[b % alphabet.length]).join('');
    }

    function prefix(cfg) {
        return `gh/${cfg.id}`;
    }

    // ------------------------------------------------------------ UI sync

    const CONTENT_TYPES = {
        html: 'text/html; charset=utf-8',
        js: 'application/javascript; charset=utf-8',
        css: 'text/css; charset=utf-8',
        svg: 'image/svg+xml',
        woff2: 'font/woff2',
        json: 'application/json',
        png: 'image/png',
        ico: 'image/x-icon'
    };

    function contentType(path) {
        const ext = path.split('.').pop().toLowerCase();
        return CONTENT_TYPES[ext] || 'application/octet-stream';
    }

    async function inflate(bytes) {
        const stream = new Blob([bytes]).stream().pipeThrough(new DecompressionStream('gzip'));
        return new Uint8Array(await new Response(stream).arrayBuffer());
    }

    // True on the cached dashboard (app/), false on the loader page.
    function inApp() {
        return /\/app\/(index\.html)?$/.test(root.location.pathname);
    }

    function shellUrl(path) {
        return new URL(path, new URL(inApp() ? '../' : './', root.location.href)).href;
    }

    function appUrl(path) {
        return shellUrl(`app${path}`);
    }

    // ------------------------------------------------------------ appearance
    //
    // The loader wears the box's theme. Source: the retained bootstrap
    // (window.__ghBoot={...}), read as data and never executed. Rules are those
    // of data/js/boot.js; colours come from theme-system.css (the box's cached
    // copy, else the loader's own), so no palette is repeated here. The result
    // is kept as a snapshot so the next start is right from the first frame.

    // The colours the loader paints. A theme (v:3) must have the 6 base ones;
    // the others are roles a theme may pin: a missing one is painted with its
    // «auto» formula from theme-system.css. Any colour may carry an alpha.
    const BASE = ['bg', 'text', 'accent', 'accent-2', 'temp', 'humid'];
    // SEEDS: the 12 colours an old (v:1 / v:2) file must have; PAINTED: the
    // roles the loader paints when a theme pins them («Свет» / «Тень» too).
    const SEEDS = BASE.concat(['surface', 'muted', 'success', 'danger', 'warning', 'on-accent']);
    const PAINTED = SEEDS.concat(['light', 'shade']);
    const HEX_COLOR = /^#[0-9a-f]{6}([0-9a-f]{2})?$/i;
    const DEFAULT_THEME = 'dark-mystic';

    function parseBootstrap(text) {
        const match = /window\.__ghBoot\s*=\s*(\{[\s\S]*\})\s*;?\s*$/.exec(String(text || ''));
        if (!match) {
            return null;
        }
        try {
            const boot = JSON.parse(match[1]);
            return boot && typeof boot === 'object' ? boot : null;
        } catch (error) {
            return null;
        }
    }

    // v:3 needs the base; an older file (v:1 / v:2) all 12 colours, as the
    // dashboard does (theme-manager legacyColours).
    function validColors(colors, keys = BASE) {
        return !!colors && keys.every((seed) => HEX_COLOR.test(String(colors[seed] || '')));
    }

    function pickColors(colors) {
        const out = {};
        PAINTED.forEach((seed) => {
            if (HEX_COLOR.test(String(colors[seed] || ''))) {
                out[seed] = String(colors[seed]).toLowerCase();
            }
        });
        return out;
    }

    // Colours of a built-in theme from the text of theme-system.css.
    function themeColors(css, id) {
        const text = String(css || '').replace(/\/\*[\s\S]*?\*\//g, '');
        const rules = /([^{}]+)\{([^{}]*)\}/g;
        for (let rule = rules.exec(text); rule; rule = rules.exec(text)) {
            if (rule[1].indexOf(`[data-theme="${id}"]`) < 0) {
                continue;
            }
            const colors = {};
            rule[2].replace(/--c-([a-z0-9-]+)\s*:\s*(#[0-9a-f]{6}(?:[0-9a-f]{2})?)\s*;/gi, (all, seed, value) => {
                colors[seed] = value;
                return all;
            });
            if (validColors(colors)) {
                return pickColors(colors);
            }
        }
        return null;
    }

    function colorMode(hex) {
        const channel = (at) => {
            const value = parseInt(hex.slice(at, at + 2), 16) / 255;
            return value <= 0.03928 ? value / 12.92 : Math.pow((value + 0.055) / 1.055, 2.4);
        };
        return 0.2126 * channel(1) + 0.7152 * channel(3) + 0.0722 * channel(5) > 0.4 ? 'light' : 'dark';
    }

    // {theme, mode, c, language} of a parsed bootstrap. stored(key) reads this
    // browser's own choice, used when the box has none. cssTexts: theme CSS
    // candidates, best first. null when no colours are found.
    function resolveAppearance(boot, cssTexts, stored) {
        const own = stored || (() => null);
        const theme = String((boot.theme_configured === true ? boot.theme : own('theme')) || '').trim();
        const language = String((boot.language_configured === true ? boot.language : own('language')) || '').toLowerCase();
        const out = {
            theme: DEFAULT_THEME,
            mode: 'dark',
            c: null,
            language: /^ru/.test(language) ? 'ru' : (/^en/.test(language) ? 'en' : '')
        };
        let customs = [];
        let required = BASE;
        try {
            const parsed = JSON.parse(boot.custom_themes || '{}');
            customs = Array.isArray(parsed.themes) ? parsed.themes : [];
            required = Number(parsed.v) >= 3 ? BASE : SEEDS;
        } catch (error) {
            customs = [];
        }
        const custom = customs.find((item) => item && item.id === theme);
        if (custom && validColors(custom.c, required)) {
            out.theme = theme;
            out.mode = custom.mode === 'light' ? 'light' : 'dark';
            out.c = pickColors(custom.c);
            return out;
        }
        const ids = /^[a-z][a-z0-9-]{0,31}$/.test(theme) ? [theme, DEFAULT_THEME] : [DEFAULT_THEME];
        for (const id of ids) {
            for (const css of cssTexts) {
                const colors = themeColors(css, id);
                if (colors) {
                    out.theme = id;
                    out.mode = colorMode(colors.bg);
                    out.c = colors;
                    return out;
                }
            }
        }
        return null;
    }

    function storedItem(key) {
        try {
            return root.localStorage.getItem(key);
        } catch (error) {
            return null;
        }
    }

    function loadAppearance(boxId) {
        try {
            const saved = JSON.parse(storedItem(THEME_KEY) || 'null');
            return saved && saved.id === boxId && validColors(saved.c) ? saved : null;
        } catch (error) {
            return null;
        }
    }

    async function cachedText(url) {
        const cached = await caches.match(url, { ignoreSearch: true });
        return cached ? cached.text() : '';
    }

    async function themeCssTexts() {
        const own = await cachedText(appUrl('/css/theme-system.css')).catch(() => '');
        const shell = await root.fetch(shellUrl('css/theme-system.css'))
            .then((response) => (response.ok ? response.text() : '')).catch(() => '');
        return [own, shell];
    }

    // Bootstrap text -> appearance, saved for the next start.
    async function rememberAppearance(cfg, text) {
        const boot = parseBootstrap(text);
        const found = boot ? resolveAppearance(boot, await themeCssTexts(), storedItem) : null;
        if (!found) {
            return null;
        }
        found.id = cfg.id;
        try {
            root.localStorage.setItem(THEME_KEY, JSON.stringify(found));
        } catch (error) {
            /* storage full or denied: the theme is still applied now */
        }
        return found;
    }

    // Keeps a bootstrap for the dashboard (always as app/bootstrap.js) and
    // resolves the appearance.
    async function storeBootstrap(cfg, text) {
        try {
            const cache = await caches.open(UI_CACHE);
            await cache.put(appUrl('/bootstrap.js'), new Response(text,
                { headers: { 'Content-Type': 'application/javascript; charset=utf-8' } }));
        } catch (error) {
            /* no cache: the theme still applies */
        }
        return rememberAppearance(cfg, text);
    }

    // Appearance from the kept bootstrap (installs older than the snapshot,
    // or a fresh UI with other colours). null: nothing kept.
    async function cachedAppearance(cfg) {
        const text = await cachedText(appUrl('/bootstrap.js')).catch(() => '');
        return text ? rememberAppearance(cfg, text) : null;
    }

    // The status bar takes no alpha: the RGB of the colour.
    function setStatusBarColor(value) {
        const color = String(value || '').slice(0, 7);
        let meta = root.document.querySelector('meta[name="theme-color"]');
        if (!meta) {
            meta = root.document.createElement('meta');
            meta.name = 'theme-color';
            root.document.head.appendChild(meta);
        }
        if (meta.content !== color) {
            meta.content = color;
        }
    }

    function paint(appearance) {
        const html = root.document.documentElement;
        PAINTED.forEach((seed) => html.style.setProperty(`--c-${seed}`, appearance.c[seed] || `var(--auto-${seed})`));
        html.setAttribute('data-theme', appearance.theme);
        html.setAttribute('data-theme-mode', appearance.mode);
        setStatusBarColor(appearance.c.bg);
    }

    // First frame of the loader: the box of the link being opened, else the
    // saved one. Returns the appearance or null (defaults stay).
    function restoreAppearance() {
        const cfg = configFromHash(root.location.hash) || loadConfig();
        const saved = cfg ? loadAppearance(cfg.id) : null;
        if (saved) {
            paint(saved);
        }
        return saved;
    }

    function loadUiRecord() {
        try {
            return JSON.parse(root.localStorage.getItem(UI_KEY) || 'null');
        } catch (error) {
            return null;
        }
    }

    // Connects, reads the retained manifest and (when the build differs from
    // the cached one) downloads all UI files. onProgress({stage, percent}).
    // Resolves {online, build, updated}; rejects with error.code:
    // auth | refused | network | no_ui | timeout. The retained bootstrap is
    // stored on the way; onAppearance(appearance) as soon as it is there.
    async function syncUi(cfg, onProgress, onAppearance) {
        const report = (stage, percent) => { if (onProgress) onProgress({ stage, percent }); };
        const client = new MqttClient();
        const P = prefix(cfg);
        let manifest = null;
        let online = null;
        const files = new Map();
        let onFile = null;
        let onManifest = null;
        let onBootstrap = null;
        const bootstrapSeen = new Promise((resolve) => { onBootstrap = resolve; });
        // Stored one after another: the newest one wins.
        let bootstrapStored = Promise.resolve();
        client.onMessage = (topic, payload) => {
            if (topic === `${P}/ui/manifest`) {
                try {
                    manifest = JSON.parse(decoder.decode(payload));
                } catch (error) {
                    manifest = null;
                }
                if (onManifest) onManifest();
            } else if (topic === `${P}/online`) {
                try {
                    online = !!JSON.parse(decoder.decode(payload)).online;
                } catch (error) {
                    online = false;
                }
            } else if (topic.startsWith(`${P}/ui/f/`)) {
                files.set(topic.slice(`${P}/ui/f`.length), payload.slice());
                if (onFile) onFile();
            } else if (topic === `${P}/api/bootstrap.js`) {
                const text = decoder.decode(payload);
                bootstrapStored = bootstrapStored.then(() => storeBootstrap(cfg, text)).then((appearance) => {
                    if (appearance && onAppearance) onAppearance(appearance);
                }).catch(() => {});
                onBootstrap();
            }
        };
        // The dashboard must not open before its bootstrap is in place.
        const bootstrapReady = async () => {
            await Promise.race([bootstrapSeen, new Promise((resolve) => setTimeout(resolve, BOOTSTRAP_WAIT_MS))]);
            await bootstrapStored;
        };
        report('connect', 0);
        await client.connect(brokerUrl(cfg), `ghweb-${randomId(10)}`, cfg.u, cfg.w);
        try {
            client.subscribe([`${P}/api/bootstrap.js`, `${P}/ui/manifest`, `${P}/online`]);
            await new Promise((resolve) => {
                const timer = setTimeout(resolve, 6000);
                onManifest = () => { clearTimeout(timer); resolve(); };
            });
            onManifest = null;
            if (!manifest || !Array.isArray(manifest.files) || manifest.v !== 1) {
                const error = new Error('no_ui');
                error.code = 'no_ui';
                throw error;
            }
            const record = loadUiRecord();
            const cache = await caches.open(UI_CACHE);
            const haveIndex = !!(await cache.match(appUrl('/index.html')));
            if (record && record.build === manifest.build && record.id === cfg.id && haveIndex) {
                await bootstrapReady();
                return { online, build: manifest.build, fw: manifest.fw, updated: false };
            }

            const wanted = manifest.files.filter((file) => file && typeof file.p === 'string');
            const totalBytes = wanted.reduce((sum, file) => sum + (Number(file.n) || 0), 0) || 1;
            const progress = () => {
                let got = 0;
                wanted.forEach((file) => { if (files.has(file.p)) got += Number(file.n) || 0; });
                report('download', Math.min(99, Math.round((got / totalBytes) * 100)));
            };
            report('download', 0);
            client.subscribe(`${P}/ui/f/#`);
            await new Promise((resolve, reject) => {
                let timer = null;
                const arm = () => {
                    clearTimeout(timer);
                    // No new file for 20 s: give up (the box republishes on reconnect).
                    timer = setTimeout(() => {
                        const error = new Error('timeout');
                        error.code = 'timeout';
                        reject(error);
                    }, 20000);
                };
                const check = () => {
                    progress();
                    arm();
                    if (wanted.every((file) => files.has(file.p))) {
                        clearTimeout(timer);
                        resolve();
                    }
                };
                client.onClose = () => {
                    clearTimeout(timer);
                    const error = new Error('network');
                    error.code = 'network';
                    reject(error);
                };
                onFile = check;
                check();
            });
            onFile = null;

            report('store', 99);
            // Checked before the first write: the saved UI stays whole.
            if (wanted.some((file) => Number(file.n) && files.get(file.p).length !== Number(file.n))) {
                const error = new Error('timeout');  // a stale / partial file
                error.code = 'timeout';
                throw error;
            }
            const keep = new Set();
            for (const file of wanted) {
                let bytes = files.get(file.p);
                if (file.z) {
                    bytes = await inflate(bytes);
                }
                const url = appUrl(file.p);
                keep.add(url);
                await cache.put(url, new Response(bytes, { headers: { 'Content-Type': contentType(file.p) } }));
            }
            // Drop files of the previous UI build (bootstrap.js is not one of them).
            for (const request of await cache.keys()) {
                if (!keep.has(request.url) && !request.url.endsWith('/app/bootstrap.js')) {
                    await cache.delete(request);
                }
            }
            root.localStorage.setItem(UI_KEY, JSON.stringify({ build: manifest.build, fw: manifest.fw, id: cfg.id }));
            await bootstrapReady();
            // The new UI may carry other colours for the theme.
            const appearance = await cachedAppearance(cfg).catch(() => null);
            if (appearance && onAppearance) {
                onAppearance(appearance);
            }
            report('done', 100);
            return { online, build: manifest.build, fw: manifest.fw, updated: true, first: !record || record.id !== cfg.id };
        } finally {
            client.close();
        }
    }

    // The open dashboard (opened with the UI `record`) should go through the
    // loader: the box published another build. The same build is not tried
    // again for a while, so a download that fails cannot make a loop.
    function uiRefreshNeeded(record, boxId, manifest, tried, now) {
        if (!record || !record.build || record.id !== boxId ||
            !manifest || manifest.v !== 1 || !manifest.build || manifest.build === record.build) {
            return false;
        }
        return !tried || tried.build !== manifest.build || now < tried.at || now - tried.at >= UI_RETRY_MS;
    }

    async function hasCachedUi() {
        const record = loadUiRecord();
        if (!record || typeof caches === 'undefined') {
            return false;
        }
        const cache = await caches.open(UI_CACHE);
        return !!(await cache.match(appUrl('/index.html')));
    }

    // ------------------------------------------------------------ shim

    // Mirror of the box allow-list (src/RemoteLink.cpp): refuse here without a
    // round trip; the box enforces it anyway.
    function remoteAllowed(method, route, body) {
        if (method === 'GET') {
            return ['/api/status', '/api/log', '/api/sensor/latest', '/api/chart/history',
                '/api/settings/device', '/api/themes', '/api/diary', '/api/diary/file',
                '/api/device/info'].indexOf(route) >= 0;
        }
        if (method === 'POST' && route === '/api/settings/device') {
            return !/"ap_(ssid|password|open)"/.test(body || '');
        }
        if (method === 'POST' && route === '/api/crash/send') {
            return true;
        }
        if (method === 'POST' && ['/api/diary/start', '/api/diary/note',
            '/api/diary/finish'].indexOf(route) >= 0) {
            return true;
        }
        return (method === 'POST' || method === 'PUT') && route === '/api/themes';
    }

    function jsonResponse(status, object) {
        return new Response(JSON.stringify(object), {
            status,
            headers: { 'Content-Type': 'application/json' }
        });
    }

    function offlineError() {
        return new TypeError('GreenHouse is offline');
    }

    function installShim() {
        const cfg = loadConfig();
        if (!cfg) {
            root.location.replace('../');
            return;
        }
        const P = prefix(cfg);
        const cid = randomId(12);
        const NativeSocket = root.WebSocket;
        const nativeFetch = root.fetch.bind(root);
        const doc = root.document;

        root.GH_REMOTE = { id: cfg.id, prefix: P };
        doc.documentElement.classList.add('gh-remote');

        const state = {
            client: null,
            connected: false,
            online: null,
            status: null,
            statusAt: 0,
            ws: {},          // type -> latest message text
            pending: new Map(),
            waiters: [],     // resolved on connect / status
            sockets: new Set(),
            reconnectMs: 2000,
            requestSeq: 0
        };

        function notifyWaiters() {
            const waiters = state.waiters;
            state.waiters = [];
            waiters.forEach((resolve) => resolve());
        }

        function waitFor(predicate, timeoutMs) {
            if (predicate()) {
                return Promise.resolve(true);
            }
            return new Promise((resolve) => {
                let done = false;
                const timer = setTimeout(() => {
                    done = true;
                    resolve(predicate());
                }, timeoutMs);
                const check = () => {
                    if (done) {
                        return;
                    }
                    if (predicate()) {
                        done = true;
                        clearTimeout(timer);
                        resolve(true);
                    } else {
                        state.waiters.push(check);
                    }
                };
                state.waiters.push(check);
            });
        }

        // Status bar of the installed app: the dashboard's own background.
        function followTheme() {
            const update = () => {
                const color = root.getComputedStyle(doc.documentElement).getPropertyValue('--c-bg').trim();
                if (HEX_COLOR.test(color)) {
                    setStatusBarColor(color);
                }
            };
            new MutationObserver(() => root.requestAnimationFrame(update))
                .observe(doc.documentElement, { attributes: true, attributeFilter: ['data-theme', 'data-theme-mode'] });
            root.addEventListener('load', update);
        }

        // A new UI build on the broker while this page is open (a firmware
        // update; an app the phone brought back from the background; a
        // bookmark to app/, past the loader): download it through the loader,
        // which comes back here by itself ("#refresh"). Never under the
        // user's hands.
        const opened = loadUiRecord();
        let lastInputAt = -Infinity;
        let refreshBuild = '';
        let refreshTimer = null;

        function refreshTried() {
            try {
                return JSON.parse(root.sessionStorage.getItem(UI_TRY_KEY) || 'null');
            } catch (error) {
                return null;
            }
        }

        function userBusy() {
            if (Date.now() - lastInputAt < UI_QUIET_MS) {
                return true;
            }
            const focused = doc.activeElement;
            if (focused && focused.matches('textarea, select, [contenteditable], ' +
                'input:not([type=range]):not([type=checkbox]):not([type=radio]):not([type=button])')) {
                return true;
            }
            for (const entry of state.pending.values()) {
                if (entry.writes) {
                    return true;
                }
            }
            return Array.from(doc.querySelectorAll('[aria-modal="true"]'))
                .some((dialog) => !dialog.closest('.hidden, [aria-hidden="true"]'));
        }

        function tryRefresh() {
            if (doc.hidden || doc.readyState !== 'complete' || !state.connected || userBusy()) {
                return;
            }
            clearInterval(refreshTimer);
            refreshTimer = null;
            try {
                root.sessionStorage.setItem(UI_TRY_KEY, JSON.stringify({ build: refreshBuild, at: Date.now() }));
            } catch (error) {
                return;  // without the mark a failing download would loop
            }
            root.location.replace('../#refresh');
        }

        function onManifest(text) {
            let manifest = null;
            try {
                manifest = JSON.parse(text);
            } catch (error) {
                return;
            }
            clearInterval(refreshTimer);
            refreshTimer = null;
            if (!uiRefreshNeeded(opened, cfg.id, manifest, refreshTried(), Date.now())) {
                return;
            }
            refreshBuild = manifest.build;
            refreshTimer = setInterval(tryRefresh, 1000);
        }

        ['pointerdown', 'pointermove', 'touchmove', 'wheel', 'keydown', 'input'].forEach((type) => {
            root.addEventListener(type, () => { lastInputAt = Date.now(); }, { capture: true, passive: true });
        });

        function onMessage(topic, payload) {
            if (topic === `${P}/api/status`) {
                state.status = decoder.decode(payload);
                state.statusAt = Date.now();
            } else if (topic === `${P}/online`) {
                try {
                    state.online = !!JSON.parse(decoder.decode(payload)).online;
                } catch (error) {
                    state.online = false;
                }
                if (state.online === false) {
                    state.sockets.forEach((socket) => socket.fail());
                }
            } else if (topic.startsWith(`${P}/ws/`)) {
                const text = decoder.decode(payload);
                state.ws[topic.slice(`${P}/ws/`.length)] = text;
                state.sockets.forEach((socket) => socket.deliver(text));
            } else if (topic === `${P}/api/bootstrap.js`) {
                storeBootstrap(cfg, decoder.decode(payload)).catch(() => {});
            } else if (topic === `${P}/ui/manifest`) {
                onManifest(decoder.decode(payload));
            } else if (topic === `${P}/res/${cid}`) {
                onFrame(payload);
            }
            notifyWaiters();
        }

        function onFrame(payload) {
            const frame = parseFrame(payload);
            if (!frame) {
                return;
            }
            const entry = state.pending.get(frame.header.id);
            if (!entry) {
                return;
            }
            if (frame.header.seq === 0) {
                entry.status = frame.header.status || 502;
                entry.type = frame.header.type || 'application/octet-stream';
                entry.headers = frame.header.h || {};
            }
            entry.chunks[frame.header.seq] = frame.body.slice();
            entry.lastSeq = frame.header.end ? frame.header.seq : entry.lastSeq;
            entry.touch();
            if (entry.lastSeq >= 0) {
                for (let i = 0; i <= entry.lastSeq; i += 1) {
                    if (!entry.chunks[i]) {
                        return;  // QoS 0 keeps order, but wait for the gap anyway
                    }
                }
                entry.finish();
            }
        }

        async function connectLoop() {
            for (;;) {
                const client = new MqttClient(NativeSocket);
                client.onMessage = onMessage;
                try {
                    await client.connect(brokerUrl(cfg), `ghweb-${cid}`, cfg.u, cfg.w);
                } catch (error) {
                    await new Promise((resolve) => setTimeout(resolve, state.reconnectMs));
                    state.reconnectMs = Math.min(state.reconnectMs * 2, 15000);
                    continue;
                }
                state.reconnectMs = 2000;
                state.client = client;
                state.connected = true;
                client.subscribe([`${P}/online`, `${P}/api/status`, `${P}/api/bootstrap.js`,
                    `${P}/ui/manifest`, `${P}/ws/+`, `${P}/res/${cid}`]);
                notifyWaiters();
                await new Promise((resolve) => { client.onClose = resolve; });
                state.connected = false;
                state.client = null;
                state.sockets.forEach((socket) => socket.fail());
                state.pending.forEach((entry) => entry.fail());
                notifyWaiters();
            }
        }

        function boxReachable() {
            return state.connected && state.online !== false &&
                !!state.status && Date.now() - state.statusAt < STATUS_STALE_MS;
        }

        async function statusResponse() {
            await waitFor(boxReachable, STATUS_WAIT_MS);
            if (!boxReachable()) {
                throw offlineError();
            }
            return new Response(state.status, { status: 200, headers: { 'Content-Type': 'application/json' } });
        }

        async function rpc(method, path, body, signal) {
            await waitFor(() => state.connected, 5000);
            if (!state.connected || state.online === false) {
                throw offlineError();
            }
            state.requestSeq += 1;
            const id = `${Date.now().toString(36)}${state.requestSeq.toString(36)}`;
            return new Promise((resolve, reject) => {
                let timer = null;
                const entry = {
                    writes: method !== 'GET',
                    chunks: [],
                    lastSeq: -1,
                    status: 502,
                    type: 'application/octet-stream',
                    headers: {},
                    touch() {
                        clearTimeout(timer);
                        timer = setTimeout(() => entry.fail(), REQUEST_TIMEOUT_MS);
                    },
                    finish() {
                        clearTimeout(timer);
                        state.pending.delete(id);
                        const bytes = concat(entry.chunks.slice(0, entry.lastSeq + 1));
                        const headers = Object.assign({ 'Content-Type': entry.type }, entry.headers);
                        resolve(new Response(bytes, { status: entry.status, headers }));
                    },
                    fail(error) {
                        clearTimeout(timer);
                        state.pending.delete(id);
                        reject(error || offlineError());
                    }
                };
                if (signal) {
                    if (signal.aborted) {
                        reject(new DOMException('Aborted', 'AbortError'));
                        return;
                    }
                    signal.addEventListener('abort', () => entry.fail(new DOMException('Aborted', 'AbortError')));
                }
                state.pending.set(id, entry);
                entry.touch();
                const request = JSON.stringify({ id, c: cid, m: method, p: path, b: body || '' });
                if (!state.client || !state.client.publish(`${P}/req`, request, false)) {
                    entry.fail();
                }
            });
        }

        function bodyText(body) {
            if (body == null) {
                return '';
            }
            if (typeof body === 'string') {
                return body;
            }
            if (body instanceof URLSearchParams) {
                return body.toString();
            }
            return null;  // files / forms: never sent remotely
        }

        root.fetch = function (input, init) {
            let url;
            try {
                url = new URL(typeof input === 'string' ? input : input.url, root.location.href);
            } catch (error) {
                return nativeFetch(input, init);
            }
            if (url.origin !== root.location.origin || url.pathname.indexOf('/api/') !== 0) {
                return nativeFetch(input, init);
            }
            const options = init || {};
            const method = String(options.method || (input && input.method) || 'GET').toUpperCase();
            const route = url.pathname;
            if (route === '/api/session' || route === '/api/session/claim') {
                // One box - one dashboard is a local rule; remote never waits.
                return Promise.resolve(jsonResponse(200, { success: true, owner: true, busy: false, idle_s: 0 }));
            }
            if (method === 'GET' && route === '/api/status') {
                return statusResponse();
            }
            const body = bodyText(options.body);
            if (body === null || !remoteAllowed(method, route, body)) {
                return Promise.resolve(jsonResponse(403, { success: false, code: 'remote_forbidden' }));
            }
            return rpc(method, route + url.search, body, options.signal);
        };

        // WebSocket replacement for the dashboard's ws://<host>:81/ socket:
        // opens once the broker connection is up and replays the retained
        // device_state / sensor_data like the box does on connect.
        class RemoteSocket {
            constructor(url) {
                this.url = url;
                this.readyState = 0;
                this.binaryType = 'blob';
                this.onopen = null;
                this.onmessage = null;
                this.onclose = null;
                this.onerror = null;
                state.sockets.add(this);
                waitFor(() => state.connected && state.online !== false, 3600000).then(() => this.open());
            }

            open() {
                if (this.readyState !== 0 || !state.connected) {
                    return;
                }
                this.readyState = 1;
                if (this.onopen) this.onopen({ type: 'open' });
                ['device_state', 'sensor_data'].forEach((type) => {
                    if (state.ws[type]) this.deliver(state.ws[type]);
                });
            }

            deliver(text) {
                if (this.readyState === 1 && this.onmessage) {
                    this.onmessage({ type: 'message', data: text });
                }
            }

            fail() {
                if (this.readyState === 3) {
                    return;
                }
                this.readyState = 3;
                state.sockets.delete(this);
                if (this.onclose) this.onclose({ type: 'close', code: 1006 });
            }

            send() { /* the dashboard sends nothing that matters remotely */ }

            close() {
                this.fail();
            }

            addEventListener(type, handler) {
                this[`on${type}`] = handler;
            }

            removeEventListener() {}
        }

        function SocketShim(url, protocols) {
            if (/^wss?:\/\/[^/]+:81\//.test(String(url))) {
                return new RemoteSocket(url);
            }
            return protocols === undefined ? new NativeSocket(url) : new NativeSocket(url, protocols);
        }
        SocketShim.CONNECTING = 0;
        SocketShim.OPEN = 1;
        SocketShim.CLOSING = 2;
        SocketShim.CLOSED = 3;
        root.WebSocket = SocketShim;

        const saved = loadAppearance(cfg.id);
        if (saved) {
            setStatusBarColor(saved.c.bg);
        }
        followTheme();
        connectLoop();
    }

    const api = {
        MqttClient,
        codec: { encodeConnect, encodeSubscribe, encodePublish, decodePackets, parsePublish, parseFrame, encodeLength },
        loader: { loadConfig, saveConfig, forgetBox, configFromHash, syncUi, hasCachedUi, brokerUrl, uiRefreshNeeded },
        appearance: { parseBootstrap, resolveAppearance, themeColors, colorMode,
            restore: restoreAppearance, cached: cachedAppearance, paint },
        remoteAllowed
    };

    if (typeof module !== 'undefined' && module.exports) {
        module.exports = api;
        return;
    }
    root.GhRemote = api;
    // Inside the cached dashboard (app/): become the transport.
    if (inApp()) {
        installShim();
    }
})(typeof window !== 'undefined' ? window : globalThis);

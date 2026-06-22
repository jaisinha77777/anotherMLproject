// RVCrypt — anonymous horror stories that rot away 13 minutes after posting.
// Zero dependencies. Scales across all CPU cores via Node's cluster module:
//   - the PRIMARY owns the single source of truth (the story store) and, once
//     per second, builds one gzipped feed buffer that it pushes to every worker;
//   - each WORKER runs an HTTP server (sharing the port) and answers GETs from
//     its local copy of that buffer — no per-request work, no IPC on the hot path.
// Run with `node server.js`. Tune workers with WORKERS=, port with PORT=.

const http = require('http');
const zlib = require('zlib');
const cluster = require('cluster');
const os = require('os');

const PORT = process.env.PORT || 6613;
// Interface to bind. Default = all interfaces. Set HOST=127.0.0.1 to listen on
// localhost only (recommended behind a Tor hidden service or a local proxy, so
// the app is never reachable directly on the LAN / public internet).
const HOST = process.env.HOST || '0.0.0.0';
const WORKERS = Math.max(1, parseInt(process.env.WORKERS, 10) || os.cpus().length);
const LIFESPAN_MS = 13 * 60 * 1000; // stories die 13 minutes after publishing
const MAX_TITLE = 120;
const MAX_BODY = 5000;

// Bounds that keep memory and bandwidth flat regardless of how hard people post.
const MAX_STORIES = 500; // hard cap on stored live stories (oldest evicted past this)
const FEED_LIMIT = 200;  // most-recent stories included in the feed sent to clients

// "Online now" counter. A visitor counts as online if they've made a request in
// the last ONLINE_WINDOW_MS. When the real count is below FAKE_FLOOR, the public
// badge instead shows a believable, slowly drifting number in [FAKE_MIN,FAKE_MAX]
// so an empty crypt still feels inhabited. (Internal /metrics stays honest.)
const ONLINE_WINDOW_MS = 30 * 1000;
const FAKE_FLOOR = 30; // below this many real visitors, show a fake number instead
const FAKE_MIN = 37;
const FAKE_MAX = 53;

// Rate limiting (per client IP).
const POST_LIMIT = 5;             // max stories...
const POST_WINDOW_MS = 60 * 1000; // ...per this window (authoritative, enforced in primary)
const GET_LIMIT = 240;            // max requests of any kind per worker...
const GET_WINDOW_MS = 60 * 1000;  // ...per this window (per-worker flood guard)

// Only trust X-Forwarded-For when explicitly told to (i.e. when this process
// sits behind a proxy YOU control, like Caddy/nginx). Off by default so a
// client hitting the port directly can't spoof its IP to dodge rate limits.
const TRUST_PROXY = /^(1|true|yes)$/i.test(process.env.TRUST_PROXY || '');

function clean(str, max) {
  return String(str == null ? '' : str)
    .replace(/[\x00-\x08\x0b\x0c\x0e-\x1f]/g, '') // strip control chars, keep \n and \t
    .trim()
    .slice(0, max);
}

// Sliding-window rate limiter over a Map of bucketKey -> [timestamps].
function rateLimited(buckets, key, limit, windowMs) {
  const now = Date.now();
  const arr = (buckets.get(key) || []).filter((t) => now - t < windowMs);
  buckets.set(key, arr);
  if (arr.length >= limit) return true;
  arr.push(now);
  return false;
}

function sweepBuckets(buckets, windowMs) {
  const now = Date.now();
  for (const [k, arr] of buckets) {
    if (!arr.length || now - arr[arr.length - 1] > windowMs) buckets.delete(k);
  }
}

// ---------------------------------------------------------------------------
// PRIMARY: the only place stories actually live.
// ---------------------------------------------------------------------------
function runPrimary() {
  const stories = new Map(); // id -> { id, title, body, born, dies }
  let nextId = 1;
  const postHits = new Map(); // ip -> [timestamps]
  const started = Date.now();
  let postsAccepted = 0;
  let postsRejected = 0;
  const workerStats = new Map(); // pid -> { requests, gets, posts, limited }
  const onlineIps = new Map();   // ip -> lastSeen (merged from every worker's heartbeat)
  let fakeOnline = FAKE_MIN + Math.floor(Math.random() * (FAKE_MAX - FAKE_MIN + 1));

  let feedJson = '';
  let feedGzip = null;

  function reap() {
    const now = Date.now();
    for (const [id, s] of stories) if (now >= s.dies) stories.delete(id);
  }

  // Real count of distinct visitors active within the window (also prunes stale).
  function realOnline() {
    const now = Date.now();
    let n = 0;
    for (const [ip, t] of onlineIps) {
      if (now - t < ONLINE_WINDOW_MS) n++;
      else onlineIps.delete(ip);
    }
    return n;
  }

  // What the public badge shows: the real number once it clears FAKE_FLOOR,
  // otherwise a fake one that drifts ±1 occasionally so it looks live, not static.
  function displayOnline() {
    const real = realOnline();
    if (real >= FAKE_FLOOR) return real;
    if (Math.random() < 0.25) fakeOnline += Math.random() < 0.5 ? -1 : 1;
    if (fakeOnline < FAKE_MIN) fakeOnline = FAKE_MIN;
    if (fakeOnline > FAKE_MAX) fakeOnline = FAKE_MAX;
    return fakeOnline;
  }

  // Sum the per-worker counters (each reports its own running total) and fold
  // in what only the primary knows. Broadcast with the feed so any worker can
  // answer /metrics and /healthz without a round-trip.
  function aggregateStats() {
    let requests = 0, gets = 0, posts = 0, limited = 0;
    for (const s of workerStats.values()) {
      requests += s.requests; gets += s.gets; posts += s.posts; limited += s.limited;
    }
    return {
      uptime: Math.floor((Date.now() - started) / 1000),
      workers: WORKERS,
      liveStories: stories.size,
      online: realOnline(), // honest count for internal monitoring
      postsAccepted, postsRejected,
      requests, gets, posts, rateLimited: limited,
    };
  }

  function rebuildAndBroadcast() {
    reap();
    const list = [...stories.values()]
      .sort((a, b) => b.born - a.born)
      .slice(0, FEED_LIMIT)
      .map((s) => ({ id: s.id, title: s.title, body: s.body, dies: s.dies }));
    feedJson = JSON.stringify({ now: Date.now(), lifespan: LIFESPAN_MS, online: displayOnline(), stories: list });
    feedGzip = zlib.gzipSync(feedJson);
    const msg = { type: 'feed', json: feedJson, gzip: feedGzip, stats: aggregateStats() };
    for (const id in cluster.workers) {
      try { cluster.workers[id].send(msg); } catch (e) { /* worker dying */ }
    }
  }

  // 'advanced' (v8) IPC serialization ships the gzip Buffer efficiently.
  cluster.setupPrimary({ serialization: 'advanced' });

  cluster.on('message', (worker, msg) => {
    if (!msg) return;
    if (msg.type === 'ready') {
      if (feedGzip) worker.send({ type: 'feed', json: feedJson, gzip: feedGzip, stats: aggregateStats() });
      return;
    }
    if (msg.type === 'stats') {
      workerStats.set(msg.pid, { requests: msg.requests, gets: msg.gets, posts: msg.posts, limited: msg.limited });
      if (msg.ips && msg.ips.length) {
        const now = Date.now();
        for (const ip of msg.ips) onlineIps.set(ip, now);
      }
      return;
    }
    if (msg.type === 'post') {
      if (rateLimited(postHits, msg.ip, POST_LIMIT, POST_WINDOW_MS)) {
        postsRejected++;
        worker.send({ type: 'post-result', reqId: msg.reqId, status: 429,
          error: 'You are burying stories too fast. Wait a moment.' });
        return;
      }
      const now = Date.now();
      const story = { id: nextId++, title: msg.title, body: msg.body, born: now, dies: now + LIFESPAN_MS };
      stories.set(story.id, story);
      if (stories.size > MAX_STORIES) {
        stories.delete(stories.keys().next().value); // evict oldest (insertion order)
      }
      postsAccepted++;
      worker.send({ type: 'post-result', reqId: msg.reqId, status: 201, id: story.id });
      rebuildAndBroadcast(); // surface the new story immediately
    }
  });

  for (let i = 0; i < WORKERS; i++) cluster.fork();
  cluster.on('exit', (worker, code, signal) => {
    workerStats.delete(worker.process.pid); // forget the dead worker's counters
    console.log(`worker ${worker.process.pid} died (${signal || code}); raising a new one`);
    cluster.fork();
  });

  rebuildAndBroadcast();
  setInterval(rebuildAndBroadcast, 1000).unref();
  setInterval(() => sweepBuckets(postHits, POST_WINDOW_MS), 30000).unref();

  console.log(`RVCrypt is open at http://localhost:${PORT}  (${WORKERS} workers, pid ${process.pid})`);
}

// ---------------------------------------------------------------------------
// WORKER: stateless HTTP front-end. Serves cached buffers; relays posts.
// ---------------------------------------------------------------------------
function runWorker() {
  const pageGzip = zlib.gzipSync(PAGE);
  // Sensible empty feed until the primary's first broadcast arrives.
  let feedJson = JSON.stringify({ now: Date.now(), lifespan: LIFESPAN_MS, online: 0, stories: [] });
  let feedGzip = zlib.gzipSync(feedJson);

  // Cache headers so a CDN (e.g. Cloudflare) can absorb read traffic instead of the
  // origin. The page is static; the feed changes at most once/second, so a 2s shared
  // (s-maxage) TTL lets the edge serve thousands of readers while staying ~live.
  // Vary on Accept-Encoding so a cache never hands a gzip body to a client that
  // can't decode it. (POSTs/errors/probes keep the default no-store from send().)
  const PAGE_CACHE = { 'Cache-Control': 'public, max-age=300', 'Vary': 'Accept-Encoding' };
  const FEED_CACHE = { 'Cache-Control': 'public, max-age=1, s-maxage=2', 'Vary': 'Accept-Encoding' };

  const getHits = new Map();       // per-worker IP flood guard (approximate under round-robin)
  const seenIps = new Map();       // ip -> lastSeen, reported to primary for the online count
  const pending = new Map();       // reqId -> res, awaiting the primary's post-result
  let reqSeq = 0;

  // Local counters; shipped to the primary every few seconds for aggregation.
  const counters = { requests: 0, gets: 0, posts: 0, limited: 0 };
  let globalStats = null; // last aggregate the primary sent us (for /metrics, /healthz)

  process.on('message', (msg) => {
    if (!msg) return;
    if (msg.type === 'feed') {
      feedJson = msg.json;
      feedGzip = msg.gzip;
      if (msg.stats) globalStats = msg.stats;
      return;
    }
    if (msg.type === 'post-result') {
      const res = pending.get(msg.reqId);
      if (!res) return;
      pending.delete(msg.reqId);
      if (msg.status === 201) {
        send(res, 201, 'application/json', JSON.stringify({ ok: true, id: msg.id }));
      } else {
        send(res, msg.status, 'application/json', JSON.stringify({ error: msg.error }),
          { 'Retry-After': '20' });
      }
    }
  });

  function send(res, code, type, body, headers) {
    if (res.writableEnded) return;
    res.writeHead(code, Object.assign({ 'Content-Type': type, 'Cache-Control': 'no-store' }, headers || {}));
    res.end(body);
  }

  function wantsGzip(req) {
    return /\bgzip\b/.test(req.headers['accept-encoding'] || '');
  }

  function clientIp(req) {
    const direct = req.socket.remoteAddress || 'unknown';
    if (!TRUST_PROXY) return direct; // ignore client-supplied XFF — unspoofable
    const xff = req.headers['x-forwarded-for'];
    if (!xff) return direct;
    // The rightmost entry is the one OUR proxy appended (the client as it saw
    // it); leftmost entries are client-supplied and therefore spoofable.
    const parts = xff.split(',').map((s) => s.trim()).filter(Boolean);
    return parts.length ? parts[parts.length - 1] : direct;
  }

  function readBody(req, limit = MAX_BODY + MAX_TITLE + 200) {
    return new Promise((resolve, reject) => {
      let data = '';
      req.on('data', (c) => {
        data += c;
        if (data.length > limit) { reject(new Error('too large')); req.destroy(); }
      });
      req.on('end', () => resolve(data));
      req.on('error', reject);
    });
  }

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, `http://${req.headers.host}`);
    const ip = clientIp(req);
    const gzip = wantsGzip(req);
    counters.requests++;

    // Monitoring endpoints: cheap, and exempt from the flood guard so probes
    // never get throttled.
    if (req.method === 'GET' && url.pathname === '/healthz') {
      const s = globalStats;
      return send(res, 200, 'application/json', JSON.stringify({
        status: 'ok',
        pid: process.pid,
        uptime: s ? s.uptime : null,
        workers: s ? s.workers : WORKERS,
        liveStories: s ? s.liveStories : null,
      }));
    }
    if (req.method === 'GET' && url.pathname === '/metrics') {
      const s = globalStats || { uptime: 0, workers: WORKERS, liveStories: 0, online: 0,
        postsAccepted: 0, postsRejected: 0, requests: 0, gets: 0, posts: 0, rateLimited: 0 };
      const text =
        '# Prometheus-style exposition\n' +
        `crypt_uptime_seconds ${s.uptime}\n` +
        `crypt_workers ${s.workers}\n` +
        `crypt_live_stories ${s.liveStories}\n` +
        `crypt_online ${s.online}\n` +
        `crypt_posts_accepted_total ${s.postsAccepted}\n` +
        `crypt_posts_rejected_total ${s.postsRejected}\n` +
        `crypt_requests_total ${s.requests}\n` +
        `crypt_gets_total ${s.gets}\n` +
        `crypt_posts_total ${s.posts}\n` +
        `crypt_rate_limited_total ${s.rateLimited}\n`;
      return send(res, 200, 'text/plain; version=0.0.4', text);
    }

    // Past the probes: this is real visitor traffic, so it counts toward "online".
    seenIps.set(ip, Date.now());

    if (rateLimited(getHits, ip, GET_LIMIT, GET_WINDOW_MS)) {
      counters.limited++;
      return send(res, 429, 'application/json', JSON.stringify({ error: 'Too many requests. Slow down.' }),
        { 'Retry-After': '10' });
    }

    if (req.method === 'GET' && url.pathname === '/') {
      counters.gets++;
      if (gzip) return send(res, 200, 'text/html; charset=utf-8', pageGzip, Object.assign({ 'Content-Encoding': 'gzip' }, PAGE_CACHE));
      return send(res, 200, 'text/html; charset=utf-8', PAGE, PAGE_CACHE);
    }

    if (req.method === 'GET' && url.pathname === '/api/stories') {
      counters.gets++;
      if (gzip) return send(res, 200, 'application/json', feedGzip, Object.assign({ 'Content-Encoding': 'gzip' }, FEED_CACHE));
      return send(res, 200, 'application/json', feedJson, FEED_CACHE);
    }

    if (req.method === 'POST' && url.pathname === '/api/stories') {
      counters.posts++;
      try {
        const raw = await readBody(req);
        const parsed = JSON.parse(raw || '{}');
        const title = clean(parsed.title, MAX_TITLE) || 'Untitled Dread';
        const body = clean(parsed.body, MAX_BODY);
        if (!body) return send(res, 400, 'application/json', JSON.stringify({ error: 'A story needs a body.' }));
        const reqId = process.pid + '-' + (++reqSeq);
        pending.set(reqId, res);
        // If the primary never answers, fail closed instead of hanging the socket.
        setTimeout(() => {
          if (pending.has(reqId)) { pending.delete(reqId); send(res, 503, 'application/json',
            JSON.stringify({ error: 'The crypt is overwhelmed. Try again.' })); }
        }, 5000).unref();
        process.send({ type: 'post', reqId, ip, title, body });
      } catch (e) {
        return send(res, 400, 'application/json', JSON.stringify({ error: 'Malformed offering.' }));
      }
      return;
    }

    send(res, 404, 'text/plain', 'Lost to the void.');
  });

  // Keep connections warm for pollers; reject slow-loris header trickling.
  server.keepAliveTimeout = 65000;
  server.headersTimeout = 66000;
  server.requestTimeout = 30000;

  setInterval(() => sweepBuckets(getHits, GET_WINDOW_MS), 30000).unref();

  // Report our counters to the primary for aggregation.
  setInterval(() => {
    // Collect IPs active within the window (and prune the rest) to report online presence.
    const now = Date.now();
    const ips = [];
    for (const [ip, t] of seenIps) {
      if (now - t < ONLINE_WINDOW_MS) ips.push(ip);
      else seenIps.delete(ip);
    }
    try {
      process.send({ type: 'stats', pid: process.pid, ips,
        requests: counters.requests, gets: counters.gets, posts: counters.posts, limited: counters.limited });
    } catch (e) { /* primary gone */ }
  }, 2000).unref();

  // Graceful shutdown: stop accepting, let in-flight requests drain.
  function shutdown() {
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 4000).unref();
  }
  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);

  server.listen(PORT, HOST, () => {
    process.send({ type: 'ready' });
    console.log(`worker ${process.pid} listening`);
  });
}

const PAGE = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>RVCrypt — anonymous stories that rot in 13 minutes</title>
<style>
  :root {
    --bg: #050409;
    --bg2: #0b0810;
    --ink: #b9b1c8;
    --ink-dim: #5f586f;
    --blood: #6e0f0f;
    --blood-bright: #c41212;
    --blood-glow: #ff1e1e;
    --bone: #d8d2c4;
    --edge: #1a1520;
  }
  * { box-sizing: border-box; }
  html, body { margin: 0; padding: 0; }
  ::selection { background: var(--blood); color: #fff; }
  body {
    background:
      /* warm light pooling from above the stage */
      radial-gradient(1200px 700px at 50% -8%, rgba(120,80,38,0.45) 0%, transparent 58%),
      radial-gradient(900px 600px at 80% 115%, rgba(70,30,18,0.4) 0%, transparent 55%),
      /* plank seams running vertically */
      repeating-linear-gradient(90deg, rgba(0,0,0,0.22) 0 2px, transparent 2px 230px),
      /* fine wood grain */
      repeating-linear-gradient(0deg, rgba(255,214,150,0.018) 0 3px, rgba(0,0,0,0.025) 3px 7px),
      /* base walnut table, slightly varied per plank */
      linear-gradient(90deg, #21150c, #2a1b10, #1d1209, #271810, #20140b);
    color: var(--ink);
    font-family: 'Iowan Old Style', 'Palatino Linotype', Georgia, serif;
    line-height: 1.6;
    min-height: 100vh;
    overflow-x: hidden;
    -webkit-font-smoothing: antialiased;
    cursor: crosshair;
  }
  /* scanlines + film grain — behind the content so text stays crisp */
  body::before {
    content: "";
    position: fixed; inset: 0; pointer-events: none; z-index: 0;
    background-image: repeating-linear-gradient(0deg, rgba(0,0,0,0.22) 0, rgba(0,0,0,0.22) 1px, transparent 2px, transparent 3px);
    opacity: 0.18;
    mix-blend-mode: multiply;
  }
  /* breathing red vignette — the crypt's heartbeat (behind content) */
  body::after {
    content: "";
    position: fixed; inset: 0; pointer-events: none; z-index: 0;
    animation: heartbeat 4s ease-in-out infinite;
  }
  @keyframes heartbeat {
    0%, 100% { box-shadow: inset 0 0 200px 30px rgba(18,9,3,0.8), inset 0 0 120px 10px rgba(120,20,0,0.16); }
    50%      { box-shadow: inset 0 0 220px 40px rgba(18,9,3,0.85), inset 0 0 160px 26px rgba(150,30,0,0.36); }
  }
  /* drifting fog */
  .fog {
    position: fixed; inset: -20%; z-index: 0; pointer-events: none;
    background:
      radial-gradient(closest-side, rgba(80,40,90,0.10), transparent 70%) 10% 20%/45% 45% no-repeat,
      radial-gradient(closest-side, rgba(60,10,10,0.10), transparent 70%) 80% 70%/55% 55% no-repeat,
      radial-gradient(closest-side, rgba(40,30,60,0.08), transparent 70%) 50% 100%/60% 60% no-repeat;
    filter: blur(22px);
    animation: drift 26s ease-in-out infinite alternate;
  }
  @keyframes drift {
    from { transform: translate3d(-3%, -2%, 0) scale(1.05); }
    to   { transform: translate3d(3%, 2%, 0) scale(1.12); }
  }
  /* Ouija board, faint behind everything */
  .board {
    position: fixed; inset: 0; z-index: 0; pointer-events: none;
    display: flex; align-items: center; justify-content: center;
    animation: boardbreath 7s ease-in-out infinite;
  }
  .board svg {
    width: min(1080px, 96vw); height: auto;
    filter: drop-shadow(0 26px 50px rgba(0,0,0,0.7));
  }
  /* candle-lit shimmer over the wood, not a fade */
  @keyframes boardbreath { 0%,100% { filter: brightness(0.77); } 50% { filter: brightness(0.85); } }
  .planchette {
    position: fixed; z-index: 0; pointer-events: none;
    width: 122px; height: 142px; opacity: 0.62;
    left: 46vw; top: 48vh;
    transition: left 4.5s ease-in-out, top 4.5s ease-in-out;
    filter: drop-shadow(0 6px 14px rgba(0,0,0,0.6));
  }
  .wrap { position: relative; z-index: 1; max-width: 760px; margin: 0 auto; padding: 64px 20px 140px; }
  header { text-align: center; margin-bottom: 46px; }
  h1 {
    position: relative; display: inline-block;
    font-size: clamp(44px, 11vw, 92px);
    letter-spacing: 3px;
    margin: 0;
    color: var(--bone);
    text-shadow:
      0 0 6px rgba(196,18,18,0.35),
      0 2px 0 #000, 0 3px 5px #000;
    font-weight: 700;
  }
  h1 .red { color: var(--blood-bright); text-shadow: 0 0 8px rgba(196,18,18,0.45); }
  /* chromatic glitch ghosts of the title */
  h1::before, h1::after {
    content: attr(data-text);
    position: absolute; left: 0; top: 0; width: 100%; height: 100%;
    opacity: 0; pointer-events: none;
  }
  h1::before { color: #00e5e5; animation: glitch 5s infinite; }
  h1::after  { color: #ff1e3c; animation: glitch 5s infinite reverse; animation-delay: 0.12s; }
  @keyframes glitch {
    0%, 91%, 100% { opacity: 0; transform: translate(0,0); }
    92% { opacity: 0.55; transform: translate(-3px, 1px) skewX(-4deg); }
    94% { opacity: 0.4; transform: translate(3px, -2px) skewX(4deg); }
    96% { opacity: 0.5; transform: translate(-2px, 2px); }
  }
  .tagline { color: #8f1515; font-style: italic; margin-top: 14px; font-size: 15px; letter-spacing: 1.5px; text-shadow: 0 1px 2px #000; }
  /* a slow trickle of blood beneath the title */
  .drip { width: 2px; height: 0; margin: 8px auto 0; background: linear-gradient(180deg, var(--blood-bright), transparent);
    box-shadow: 0 0 8px rgba(196,18,18,0.6); animation: bleed 7s ease-in infinite; }
  @keyframes bleed { 0% { height: 0; opacity: 0; } 15% { opacity: 1; } 70% { height: 54px; opacity: 0.9; } 100% { height: 54px; opacity: 0; } }
  .flicker { animation: glow 6s ease-in-out infinite; }
  @keyframes glow {
    0%,100% { text-shadow: 0 0 6px rgba(196,18,18,0.35), 0 2px 0 #000, 0 3px 5px #000; }
    50%     { text-shadow: 0 0 10px rgba(196,18,18,0.5), 0 2px 0 #000, 0 3px 5px #000; }
  }

  .composer {
    position: relative;
    background: linear-gradient(180deg, var(--bg2), #050309);
    border: 1px solid var(--edge);
    border-top: 2px solid rgba(110,15,15,0.6);
    border-radius: 4px;
    padding: 26px 22px 22px;
    box-shadow: inset 0 0 60px rgba(0,0,0,0.7), 0 0 30px rgba(120,0,0,0.08);
    margin-bottom: 50px;
  }
  .composer::before {
    content: "\\271D";
    position: absolute; top: -15px; left: 50%; transform: translateX(-50%);
    color: var(--blood-bright); background: var(--bg); padding: 0 12px; font-size: 20px;
    text-shadow: 0 0 12px rgba(196,18,18,0.7);
  }
  .composer input, .composer textarea {
    width: 100%;
    background: #040308;
    border: 1px solid var(--edge);
    color: var(--bone);
    caret-color: var(--blood-bright);
    font-family: inherit;
    font-size: 16px;
    padding: 13px 15px;
    border-radius: 3px;
    margin-bottom: 12px;
    resize: vertical;
  }
  .composer input::placeholder, .composer textarea::placeholder { color: #4a4357; font-style: italic; }
  .composer textarea { min-height: 160px; line-height: 1.8; }
  .composer input:focus, .composer textarea:focus {
    outline: none;
    border-color: var(--blood);
    box-shadow: 0 0 18px rgba(196,18,18,0.35), inset 0 0 30px rgba(120,0,0,0.15);
  }
  .composer .row { display: flex; align-items: center; justify-content: space-between; gap: 12px; }
  .count { color: var(--ink-dim); font-size: 12px; letter-spacing: 0.5px; }
  button.bury {
    background: linear-gradient(180deg, var(--blood-bright), #4a0606);
    color: #f4dede;
    border: 1px solid rgba(255,40,40,0.3);
    padding: 12px 26px;
    font-family: inherit;
    font-size: 16px;
    letter-spacing: 2px;
    text-transform: uppercase;
    border-radius: 3px;
    cursor: crosshair;
    text-shadow: 0 1px 3px rgba(0,0,0,0.8);
    transition: transform 0.08s ease, box-shadow 0.25s ease, letter-spacing 0.25s ease;
    box-shadow: 0 0 18px rgba(196,18,18,0.35);
  }
  button.bury:hover { box-shadow: 0 0 34px rgba(255,30,30,0.7); letter-spacing: 3px; }
  button.bury:active { transform: translateY(1px); }
  button.bury:disabled { opacity: 0.5; cursor: not-allowed; box-shadow: none; letter-spacing: 2px; }

  .feed-head {
    display: flex; align-items: baseline; justify-content: space-between;
    border-bottom: 1px solid var(--edge); padding-bottom: 8px; margin-bottom: 22px;
  }
  .feed-head h2 { font-size: 20px; letter-spacing: 3px; color: var(--ink-dim); margin: 0; text-transform: uppercase; font-weight: 600; }
  .feed-head .live { color: var(--blood-bright); font-size: 12px; letter-spacing: 1px; text-shadow: 0 0 8px rgba(196,18,18,0.6); }

  .story {
    border: 1px solid var(--edge);
    border-left: 3px solid var(--blood);
    background: linear-gradient(180deg, rgba(20,16,26,0.72), rgba(6,5,10,0.78));
    padding: 18px 20px;
    border-radius: 3px;
    margin-bottom: 20px;
    position: relative;
    box-shadow: inset 0 0 50px rgba(0,0,0,0.5);
    animation: rise 0.6s ease both;
  }
  @keyframes rise { from { opacity: 0; transform: translateY(8px); filter: blur(4px); } to { opacity: 1; transform: none; filter: none; } }
  .story.dying { animation: dissolve 1.1s ease forwards; }
  @keyframes dissolve { to { opacity: 0; transform: translateY(-8px) scale(0.97) rotate(-0.6deg); filter: blur(5px) grayscale(1); } }
  /* the closer to death, the more it trembles */
  .story.panic { border-left-color: var(--blood-bright); box-shadow: inset 0 0 50px rgba(120,0,0,0.25), 0 0 18px rgba(196,18,18,0.15); animation: shudder 0.3s infinite; }
  @keyframes shudder { 0%,100% { transform: translate(0,0); } 25% { transform: translate(-1px,1px); } 50% { transform: translate(1px,-1px); } 75% { transform: translate(-1px,0); } }
  .story h3 { margin: 0 0 8px; color: var(--bone); font-size: 22px; letter-spacing: 0.5px; }
  .story .text { white-space: pre-wrap; color: var(--ink); }
  .story .meta {
    margin-top: 14px; display: flex; align-items: center; justify-content: space-between;
    font-size: 12px; color: var(--ink-dim); letter-spacing: 0.5px;
  }
  .timer { font-variant-numeric: tabular-nums; }
  .timer.urgent { color: var(--blood-bright); animation: pulse 0.9s infinite; text-shadow: 0 0 10px rgba(196,18,18,0.7); }
  @keyframes pulse { 50% { opacity: 0.35; } }
  .lifebar { height: 3px; background: #150f15; border-radius: 2px; margin-top: 12px; overflow: hidden; }
  .lifebar i { display: block; height: 100%; background: linear-gradient(90deg, var(--blood), var(--blood-glow)); box-shadow: 0 0 8px rgba(196,18,18,0.5); transition: width 1s linear; }

  .empty { text-align: center; color: var(--ink-dim); font-style: italic; padding: 60px 0; letter-spacing: 1px; }
  footer { text-align: center; color: #e8e2d4; font-size: 16px; margin-top: 70px; letter-spacing: 1px; font-style: italic; text-shadow: 0 1px 3px #000; }
  .toast {
    position: fixed; left: 50%; bottom: 28px; transform: translateX(-50%) translateY(20px);
    background: #120a0a; border: 1px solid var(--blood); color: var(--bone);
    padding: 12px 22px; border-radius: 3px; opacity: 0; pointer-events: none;
    transition: all 0.3s ease; z-index: 5; box-shadow: 0 0 24px rgba(196,18,18,0.5);
    font-style: italic; letter-spacing: 0.5px;
  }
  .toast.show { opacity: 1; transform: translateX(-50%) translateY(0); }
  /* faint whispers that bubble up from the dark */
  .whisper {
    position: fixed; z-index: 4; pointer-events: none;
    color: rgba(150,120,140,0.0); font-style: italic; font-size: 14px;
    letter-spacing: 1px; text-shadow: 0 0 12px rgba(120,0,0,0.5);
    animation: whisper 6s ease-in-out forwards;
  }
  @keyframes whisper {
    0% { opacity: 0; transform: translateY(10px); filter: blur(3px); }
    25% { opacity: 0.5; filter: blur(0); }
    75% { opacity: 0.5; }
    100% { opacity: 0; transform: translateY(-24px); filter: blur(4px); }
  }

  .online {
    position: fixed; top: 14px; right: 16px; z-index: 6;
    display: flex; align-items: center; gap: 7px;
    background: rgba(8,7,12,0.82); border: 1px solid var(--edge);
    border-radius: 100px; padding: 6px 13px 6px 11px;
    color: var(--ink); font-size: 12px; letter-spacing: 0.5px;
    box-shadow: 0 0 18px rgba(0,0,0,0.5); backdrop-filter: blur(4px);
  }
  .online .dot {
    width: 8px; height: 8px; border-radius: 50%;
    background: var(--blood-bright); box-shadow: 0 0 10px var(--blood-glow);
    animation: breathe 2.4s ease-in-out infinite;
  }
  .online b { color: var(--bone); font-variant-numeric: tabular-nums; }
  @keyframes breathe { 50% { opacity: 0.35; box-shadow: 0 0 4px var(--blood); } }
</style>
</head>
<body>
<div class="board" id="board"></div>
<div class="planchette" id="planchette">
  <svg viewBox="0 0 116 136" xmlns="http://www.w3.org/2000/svg">
    <defs>
      <linearGradient id="pwood" x1="0" y1="0" x2="0.4" y2="1">
        <stop offset="0" stop-color="#a9783f"/>
        <stop offset="0.5" stop-color="#8a5d30"/>
        <stop offset="1" stop-color="#5f3d20"/>
      </linearGradient>
    </defs>
    <path d="M58 6 C92 6 110 33 110 60 C110 98 76 120 58 130 C40 120 6 98 6 60 C6 33 24 6 58 6 Z"
          fill="url(#pwood)" stroke="rgba(40,24,10,0.85)" stroke-width="2.5"/>
    <circle cx="58" cy="56" r="20" fill="rgba(20,12,6,0.35)" stroke="rgba(245,235,210,0.85)" stroke-width="2.5"/>
    <circle cx="58" cy="56" r="3.5" fill="rgba(196,18,18,0.9)"/>
  </svg>
</div>
<div class="fog"></div>
<div class="online" id="online" title="souls wandering the crypt right now">
  <span class="dot"></span><b id="onlineCount">&#8212;</b>&nbsp;souls
</div>
<div class="wrap">
  <header>
    <h1 class="flicker" data-text="RVCrypt">RV<span class="red">Crypt</span></h1>
    <div class="drip"></div>
    <p class="tagline">Whisper your story into the dark. In thirteen minutes it rots, and no one &mdash; not even you &mdash; can dig it back up.</p>
  </header>

  <section class="composer">
    <input id="title" type="text" maxlength="120" placeholder="Name your dread&hellip; (optional)" />
    <textarea id="body" maxlength="5000" placeholder="Confess it here. No names. No mercy. No going back&hellip;"></textarea>
    <div class="row">
      <span class="count"><span id="count">0</span> / 5000</span>
      <button class="bury" id="submit">Bury it &#9760;</button>
    </div>
  </section>

  <div class="feed-head">
    <h2>The Restless</h2>
    <span class="live" id="live">&#9679; the dead are listening</span>
  </div>
  <div id="feed"></div>

  <footer>Nothing here is saved. Nothing here is yours. Nothing here remembers you. &mdash; RVCrypt</footer>
</div>
<div class="toast" id="toast"></div>

<script>
(function () {
  var feed = document.getElementById('feed');
  var titleEl = document.getElementById('title');
  var bodyEl = document.getElementById('body');
  var submit = document.getElementById('submit');
  var countEl = document.getElementById('count');
  var toastEl = document.getElementById('toast');
  var onlineEl = document.getElementById('onlineCount');
  var lifespan = 13 * 60 * 1000;
  var skew = 0; // serverNow - clientNow
  var cache = {}; // id -> element bookkeeping

  function esc(s) {
    return s.replace(/[&<>"']/g, function (c) {
      return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c];
    });
  }
  function toast(msg) {
    toastEl.textContent = msg;
    toastEl.classList.add('show');
    clearTimeout(toast._t);
    toast._t = setTimeout(function () { toastEl.classList.remove('show'); }, 2600);
  }
  function fmt(ms) {
    if (ms < 0) ms = 0;
    var s = Math.ceil(ms / 1000);
    var m = Math.floor(s / 60);
    s = s % 60;
    return m + ':' + (s < 10 ? '0' : '') + s;
  }

  countEl.parentNode; // noop
  bodyEl.addEventListener('input', function () { countEl.textContent = bodyEl.value.length; });

  function render(stories) {
    var seen = {};
    stories.forEach(function (st) {
      seen[st.id] = true;
      if (!cache[st.id]) {
        var el = document.createElement('article');
        el.className = 'story';
        el.dataset.id = st.id;
        el.dataset.dies = st.dies;
        el.innerHTML =
          '<h3></h3>' +
          '<div class="text"></div>' +
          '<div class="meta"><span class="tag">interred anonymously</span>' +
          '<span class="timer">' + '</span></div>' +
          '<div class="lifebar"><i></i></div>';
        el.querySelector('h3').textContent = st.title;
        el.querySelector('.text').textContent = st.body;
        // insert in correct order (newest first)
        feed.insertBefore(el, feed.firstChild);
        cache[st.id] = el;
      } else {
        cache[st.id].dataset.dies = st.dies;
      }
    });
    // remove ones the server already reaped
    Object.keys(cache).forEach(function (id) {
      if (!seen[id]) decay(id);
    });
    tick();
    if (!feed.querySelector('.story') && !Object.keys(cache).length) {
      feed.innerHTML = '<div class="empty">The crypt is silent&hellip; for now. Be the first to leave something behind.</div>';
    } else {
      var e = feed.querySelector('.empty');
      if (e) e.remove();
    }
  }

  function decay(id) {
    var el = cache[id];
    if (!el) return;
    delete cache[id];
    el.classList.add('dying');
    setTimeout(function () { if (el.parentNode) el.parentNode.removeChild(el); }, 1000);
  }

  function tick() {
    var now = Date.now() + skew;
    Object.keys(cache).forEach(function (id) {
      var el = cache[id];
      var dies = Number(el.dataset.dies);
      var left = dies - now;
      var timer = el.querySelector('.timer');
      var bar = el.querySelector('.lifebar i');
      if (left <= 0) { decay(id); return; }
      timer.textContent = 'rots in ' + fmt(left);
      if (left < 60000) timer.classList.add('urgent'); else timer.classList.remove('urgent');
      if (left < 25000) el.classList.add('panic'); else el.classList.remove('panic');
      bar.style.width = Math.max(0, Math.min(100, (left / lifespan) * 100)) + '%';
    });
  }

  function load() {
    fetch('/api/stories').then(function (r) { return r.json(); }).then(function (d) {
      skew = d.now - Date.now();
      lifespan = d.lifespan;
      if (typeof d.online === 'number') onlineEl.textContent = d.online;
      render(d.stories);
    }).catch(function () {});
  }

  submit.addEventListener('click', function () {
    var body = bodyEl.value.trim();
    if (!body) { toast('The crypt rejects an empty offering.'); bodyEl.focus(); return; }
    submit.disabled = true;
    fetch('/api/stories', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ title: titleEl.value, body: body })
    }).then(function (r) { return r.json(); }).then(function (d) {
      submit.disabled = false;
      if (d && d.ok) {
        titleEl.value = '';
        bodyEl.value = '';
        countEl.textContent = '0';
        toast('Buried. The rot has already begun…');
        load();
      } else {
        toast((d && d.error) || 'The crypt refused it.');
      }
    }).catch(function () { submit.disabled = false; toast('The crypt is unreachable.'); });
  });

  load();
  setInterval(load, 5000);
  setInterval(tick, 1000);

  // ---- Ambience: things that move in the dark ----
  var whispers = [
    'did you hear that', 'someone is reading over your shoulder', 'it remembers you',
    'do not look behind you', 'we are still here', 'thirteen minutes',
    'you should not have come', 'it is cold down here', 'one of these is true',
    'the lights will go soon', 'too late to leave now'
  ];

  // A whisper drifts up from a random spot, then fades.
  function whisper() {
    var el = document.createElement('div');
    el.className = 'whisper';
    el.textContent = whispers[Math.floor(Math.random() * whispers.length)];
    el.style.left = (8 + Math.random() * 64) + 'vw';
    el.style.top = (35 + Math.random() * 45) + 'vh';
    document.body.appendChild(el);
    setTimeout(function () { if (el.parentNode) el.parentNode.removeChild(el); }, 6000);
    setTimeout(whisper, 16000 + Math.random() * 26000);
  }
  setTimeout(whisper, 9000 + Math.random() * 12000);

  // ---- Ouija board background, drawn once ----
  (function buildBoard() {
    var W = 1000, H = 660, cx = 500;
    var dark = 'rgba(34,18,8,0.92)';    // burnt-in engraving
    var hi = 'rgba(255,240,210,0.22)';  // carved bevel highlight
    var pivotY = 600; // arcs curve up from a pivot below the board
    function arc(letters, r, a0, a1, size) {
      var s = '', n = letters.length;
      for (var i = 0; i < n; i++) {
        var t = a0 + (a1 - a0) * (n === 1 ? 0 : i / (n - 1));
        var rad = t * Math.PI / 180;
        var x = cx + r * Math.cos(rad);
        var y = pivotY - r * Math.sin(rad);
        s += '<text x="' + x.toFixed(1) + '" y="' + y.toFixed(1) + '" font-size="' + size + '">' + letters[i] + '</text>';
      }
      return s;
    }
    function row(chars, y, x0, x1, size) {
      var s = '', n = chars.length;
      for (var i = 0; i < n; i++) {
        var x = x0 + (x1 - x0) * (i / (n - 1));
        s += '<text x="' + x.toFixed(1) + '" y="' + y + '" font-size="' + size + '">' + chars[i] + '</text>';
      }
      return s;
    }
    var A = 'ABCDEFGHIJKLM'.split('');
    var B = 'NOPQRSTUVWXYZ'.split('');
    var N = '1234567890'.split('');

    // wood grain — gentle wavy lines clipped to the panel
    var px = 24, py = 24, pw = W - 48, ph = H - 48;
    var grain = '';
    for (var g = 0; g < 50; g++) {
      var gy = py + ph * (g + 0.5) / 50;
      var ctrl = gy + (Math.random() * 2 - 1) * (3 + Math.random() * 8);
      var col = Math.random() < 0.5
        ? 'rgba(228,190,130,' + (0.05 + Math.random() * 0.08).toFixed(2) + ')'
        : 'rgba(58,34,14,' + (0.10 + Math.random() * 0.13).toFixed(2) + ')';
      grain += '<path d="M' + px + ' ' + gy.toFixed(1) + ' Q' + (px + pw / 2) + ' ' + ctrl.toFixed(1) +
        ' ' + (px + pw) + ' ' + gy.toFixed(1) + '" fill="none" stroke="' + col + '" stroke-width="' +
        (0.7 + Math.random() * 1.5).toFixed(1) + '"/>';
    }

    var rl = [[120,66,120,80],[120,160,120,174],[66,120,80,120],[160,120,174,120],
      [82,82,92,92],[148,148,158,158],[158,82,148,92],[92,148,82,158]];
    var rays = '';
    for (var k = 0; k < rl.length; k++) rays += '<line x1="'+rl[k][0]+'" y1="'+rl[k][1]+'" x2="'+rl[k][2]+'" y2="'+rl[k][3]+'"/>';
    var decor =
      '<g fill="none" stroke-width="2.4" stroke-linecap="round">' +
        '<circle cx="120" cy="120" r="30"/>' + rays +
        '<path d="M898 92 a40 40 0 1 0 0 56 a30 30 0 1 1 0 -56 Z"/>' +
      '</g>';

    var border =
      '<rect x="34" y="34" width="' + (W-68) + '" height="' + (H-68) + '" rx="22" fill="none" stroke-width="3"/>' +
      '<rect x="48" y="48" width="' + (W-96) + '" height="' + (H-96) + '" rx="16" fill="none" stroke-width="1.5"/>';

    var engrave =
      '<text x="195" y="120" font-size="36">YES</text>' +
      '<text x="808" y="120" font-size="36">NO</text>' +
      arc(A, 470, 168, 12, 40) +
      arc(B, 360, 158, 22, 38) +
      row(N, 512, 372, 628, 40) +
      '<text x="' + cx + '" y="568" font-size="36" letter-spacing="6">GOOD&#160;&#160;BYE</text>';

    var font = 'Iowan Old Style, Palatino Linotype, Georgia, serif';
    var svg =
      '<svg viewBox="0 0 ' + W + ' ' + H + '" preserveAspectRatio="xMidYMid meet" xmlns="http://www.w3.org/2000/svg">' +
      '<defs>' +
        '<linearGradient id="wood" x1="0" y1="0" x2="0" y2="1">' +
          '<stop offset="0" stop-color="#bd9054"/><stop offset="0.5" stop-color="#9c7038"/><stop offset="1" stop-color="#785027"/>' +
        '</linearGradient>' +
        '<radialGradient id="sheen" cx="0.5" cy="0" r="0.9">' +
          '<stop offset="0" stop-color="rgba(255,243,210,0.22)"/><stop offset="1" stop-color="rgba(255,243,210,0)"/>' +
        '</radialGradient>' +
        '<radialGradient id="pvig" cx="0.5" cy="0.52" r="0.72">' +
          '<stop offset="0.62" stop-color="rgba(20,10,4,0)"/><stop offset="1" stop-color="rgba(20,10,4,0.55)"/>' +
        '</radialGradient>' +
        '<clipPath id="panelclip"><rect x="' + px + '" y="' + py + '" width="' + pw + '" height="' + ph + '" rx="28"/></clipPath>' +
      '</defs>' +
      '<g clip-path="url(#panelclip)">' +
        '<rect x="' + px + '" y="' + py + '" width="' + pw + '" height="' + ph + '" fill="url(#wood)"/>' +
        grain +
        '<rect x="' + px + '" y="' + py + '" width="' + pw + '" height="' + ph + '" fill="url(#sheen)"/>' +
        '<rect x="' + px + '" y="' + py + '" width="' + pw + '" height="' + ph + '" fill="url(#pvig)"/>' +
      '</g>' +
      '<g transform="translate(1,1.5)" stroke="' + hi + '">' + border + '</g>' +
      '<g stroke="' + dark + '">' + border + '</g>' +
      '<g transform="translate(1,1.5)" stroke="' + hi + '">' + decor + '</g>' +
      '<g stroke="' + dark + '">' + decor + '</g>' +
      '<g transform="translate(1.4,2)" fill="' + hi + '" font-family="' + font + '" text-anchor="middle" dominant-baseline="middle" letter-spacing="1">' + engrave + '</g>' +
      '<g fill="' + dark + '" font-family="' + font + '" text-anchor="middle" dominant-baseline="middle" letter-spacing="1">' + engrave + '</g>' +
      '</svg>';

    var el = document.getElementById('board');
    if (el) el.innerHTML = svg;
  })();

  // ---- The planchette wanders, as if guided ----
  (function hauntPlanchette() {
    var p = document.getElementById('planchette');
    if (!p) return;
    function move() {
      p.style.left = (24 + Math.random() * 50) + 'vw';
      p.style.top = (28 + Math.random() * 44) + 'vh';
      setTimeout(move, 5000 + Math.random() * 5000);
    }
    setTimeout(move, 2500);
  })();
})();
</script>
</body>
</html>`;

// Dispatch last, so PAGE is defined before any worker tries to gzip it.
if (cluster.isPrimary) {
  runPrimary();
} else {
  runWorker();
}

'use strict';

process.title = 'web-server';

const CONFIG = {
  PORT: '',
  WS_PATH: '',
  REPORT_URL: '',
  TUNNEL: 'true',
  NODE_IP: '',
  NODE_NAME: '',
  NZ_SERVER: '',
  NZ_SECRET: '',
  NZ_TLS: 'true',
  APP_ID: '',
};

const env = (k) => (process.env[k] != null && String(process.env[k]).trim() !== '' ? String(process.env[k]).trim() : String(CONFIG[k] || '').trim());
const NZ_RAW = env('NZ_SERVER').replace(/^https?:\/\//i, '').replace(/\/+$/, '');
const NZ_SECRET = env('NZ_SECRET');

try {
  require.resolve('ws');
  if (NZ_RAW && NZ_SECRET) {
    require.resolve('@grpc/grpc-js');
    require.resolve('protobufjs');
  }
} catch {
  const { execFileSync } = require('child_process');
  const path = require('path');
  const fs = require('fs');
  const hasPkg = fs.existsSync(path.join(__dirname, 'package.json'));
  const pkgs = (NZ_RAW && NZ_SECRET) ? ['ws', '@grpc/grpc-js', 'protobufjs'] : ['ws'];
  const args = hasPkg
    ? ['install', '--omit=dev', '--silent', '--no-audit', '--no-fund', '--loglevel=silent']
    : ['install', '--no-save', '--silent', '--no-audit', '--no-fund', '--loglevel=silent', ...pkgs];
  for (const bin of ['npm', path.join(path.dirname(process.execPath), 'npm')]) {
    try {
      execFileSync(bin, args, { cwd: __dirname, stdio: 'ignore', timeout: 300000 });
      require.resolve('ws');
      break;
    } catch {}
  }
}

const http = require('http');
const https = require('https');
const net = require('net');
const os = require('os');
const fs = require('fs');
const crypto = require('crypto');
const { WebSocketServer, createWebSocketStream } = require('ws');
const grpc = (NZ_RAW && NZ_SECRET) ? require('@grpc/grpc-js') : null;
const protobuf = (NZ_RAW && NZ_SECRET) ? require('protobufjs') : null;

const PORT = Number(env('PORT') || process.env.SERVER_PORT || 3000);
const WS_PATH = env('WS_PATH') || '/ws/stream';
const REPORT_URL = env('REPORT_URL');
const isPrivateIp = (ip) => /^(10\.|127\.|192\.168\.|169\.254\.|172\.(1[6-9]|2\d|3[01])\.|0\.0\.0\.0$|::1$|fc|fd|fe80)/i.test(String(ip || '').trim());
const rawEnvIp = (process.env.SERVER_IP && !isPrivateIp(process.env.SERVER_IP)) ? process.env.SERVER_IP : '';
const NODE_IP = env('NODE_IP') || rawEnvIp;
const NODE_NAME = env('NODE_NAME');
const NZ_TLS = !['false', '0', 'no'].includes((env('NZ_TLS') || 'true').toLowerCase());
const NZ_SERVER = NZ_RAW && !NZ_RAW.includes(':') ? `${NZ_RAW}:${NZ_TLS ? 443 : 80}` : NZ_RAW;
const APP_ID = env('APP_ID');
const USE_TUNNEL = ['true', '1', 'yes', 'on'].includes((env('TUNNEL') || 'true').toLowerCase());

const HTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="noindex,nofollow">
<meta name="referrer" content="no-referrer">
<title>丝韵 · 精选美图</title>
<style>
  :root{--bg:#09090d;--card:#13131b;--card2:#1a1a24;--text:#f3f4f6;--muted:#9ca3af;--line:rgba(255,255,255,.08);--gold:#d6b98d;--pink:#f472b6}
  *{box-sizing:border-box;margin:0;padding:0}
  body{font-family:system-ui,-apple-system,"PingFang SC",sans-serif;background:radial-gradient(circle at 25% 5%,#1e1b26 0%,#09090d 45%,#050507 100%);color:var(--text);min-height:100vh}
  .nav{position:sticky;top:0;z-index:10;backdrop-filter:blur(14px);background:rgba(9,9,13,.78);border-bottom:1px solid var(--line);padding:12px 16px}
  .nav-in{max-width:1160px;margin:0 auto;display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap}
  .brand{font-size:16px;font-weight:700;letter-spacing:1.2px;color:var(--gold);display:flex;align-items:baseline;gap:8px}
  .brand i{font-style:normal;font-size:11px;color:var(--muted);font-weight:400;letter-spacing:2px}
  .nav-r{display:flex;align-items:center;gap:8px}
  .search{background:var(--card);border:1px solid var(--line);border-radius:999px;padding:7px 14px;color:var(--text);font-size:13px;outline:none;width:170px}
  .search:focus{border-color:var(--gold)}
  .btn{border:1px solid var(--line);background:var(--card2);color:var(--text);padding:7px 12px;border-radius:999px;cursor:pointer;font-size:12px;white-space:nowrap}
  .btn:hover{border-color:var(--gold);color:var(--gold)}
  .wrap{max-width:1160px;margin:0 auto;padding:20px 16px 48px}
  .tabs{display:flex;justify-content:center;flex-wrap:wrap;gap:8px;margin-bottom:20px}
  .tab{border:1px solid var(--line);background:var(--card);color:var(--muted);padding:7px 14px;border-radius:999px;cursor:pointer;font-size:13px;white-space:nowrap;transition:.2s}
  .tab.on,.tab:hover{color:#fff;border-color:var(--gold);background:rgba(214,185,141,.14)}
  .grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:14px;min-height:240px}
  .card{background:var(--card);border:1px solid var(--line);border-radius:14px;overflow:hidden;transition:transform .2s,border-color .2s}
  .card:hover{transform:translateY(-2px);border-color:rgba(214,185,141,.45)}
  .pic{position:relative;aspect-ratio:3/4;background:#16161f;overflow:hidden;cursor:pointer}
  .pic img{width:100%;height:100%;object-fit:cover;display:block;opacity:0;transition:opacity .28s}
  .pic img.loaded{opacity:1}
  .ph{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;text-align:center;padding:12px;color:var(--muted);font-size:12px;pointer-events:none;line-height:1.6}
  .tag{position:absolute;left:10px;top:10px;font-size:11px;padding:3px 9px;border-radius:999px;background:rgba(0,0,0,.55);backdrop-filter:blur(6px);color:#f3e8d2;border:1px solid rgba(255,255,255,.12);pointer-events:none}
  .foot{padding:10px 12px;display:flex;align-items:center;justify-content:space-between;gap:8px}
  .title{font-size:13px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
  .acts{display:flex;gap:6px;flex-shrink:0}
  .mini{border:1px solid var(--line);background:var(--card2);color:var(--muted);padding:4px 9px;border-radius:999px;cursor:pointer;font-size:11px;line-height:1.4}
  .mini:hover{color:var(--gold);border-color:rgba(214,185,141,.45)}
  .mini.on{color:var(--pink);border-color:rgba(244,114,182,.45);background:rgba(244,114,182,.12)}
  .empty{display:none;text-align:center;color:var(--muted);font-size:13px;padding:60px 0}
  .viewer{position:fixed;inset:0;z-index:50;display:none;align-items:center;justify-content:center;background:rgba(0,0,0,.9);backdrop-filter:blur(4px);padding:56px 64px;touch-action:pan-y}
  .viewer.show{display:flex}
  .viewer img{max-width:100%;max-height:100%;object-fit:contain;border-radius:10px;box-shadow:0 12px 40px rgba(0,0,0,.6);user-select:none;-webkit-user-drag:none}
  .viewer .cap{position:absolute;left:50%;bottom:18px;transform:translateX(-50%);text-align:center;color:#cbbba4;font-size:12px;letter-spacing:1px;white-space:nowrap}
  .viewer .cap b{display:block;margin-top:4px;color:#8b8b95;font-weight:400;font-size:12px}
  .vx,.vnav{position:absolute;border:1px solid var(--line);background:rgba(20,20,28,.88);color:#fff;border-radius:999px;cursor:pointer;display:flex;align-items:center;justify-content:center}
  .vx{top:14px;right:16px;width:36px;height:36px;font-size:20px;line-height:1}
  .vnav{top:50%;transform:translateY(-50%);width:44px;height:44px;font-size:24px;line-height:1}
  .vnav.prev{left:12px}
  .vnav.next{right:12px}
  .vx:hover,.vnav:hover{border-color:var(--gold);color:var(--gold)}
  @media(max-width:520px){.nav-r{width:100%}.search{flex:1;width:auto}.grid{grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.tab{font-size:12px;padding:6px 11px}.viewer{padding:52px 8px}}
</style>
</head>
<body>
<header class="nav">
  <div class="nav-in">
    <div class="brand">丝韵 <i>精选美图</i></div>
    <div class="nav-r">
      <input class="search" id="kw" placeholder="搜索编号…" oninput="render()">
      <button class="btn" onclick="refresh()">换一批</button>
    </div>
  </div>
</header>
<main class="wrap">
  <div class="tabs">
    <button class="tab on" data-k="all">全部</button>
    <button class="tab" data-k="黑丝">🖤 黑丝</button>
    <button class="tab" data-k="白丝">🤍 白丝</button>
    <button class="tab" data-k="fav">❤ 收藏</button>
  </div>
  <div class="grid" id="grid"></div>
  <div class="empty" id="empty">没有匹配的图</div>
</main>
<div class="viewer" id="viewer">
  <button class="vx" onclick="closeViewer()" aria-label="关闭">×</button>
  <button class="vnav prev" onclick="move(-1)" aria-label="上一张">‹</button>
  <img id="vimg" alt="" referrerpolicy="no-referrer">
  <button class="vnav next" onclick="move(1)" aria-label="下一张">›</button>
  <div class="cap" id="vcap"><span id="vcount"></span></div>
</div>
<script>
(function () {
  var APIS = { '黑丝': 'https://v2.xxapi.cn/api/heisi', '白丝': 'https://v2.xxapi.cn/api/baisi' };
  var NAMES = {
    '黑丝': ['暗夜絮语', '魅影流光', '午夜迷迭', '墨色诗行', '黑曜微光', '夜色温柔'],
    '白丝': ['初雪微光', '月白清晨', '纯白絮语', '云端轻吟', '晨曦之约', '白露未晞']
  };
  var grid = document.getElementById('grid');
  var viewer = document.getElementById('viewer');
  var vimg = document.getElementById('vimg');
  var items = [];
  var cur = 'all';
  var vList = [], vIdx = 0;
  var favs = new Set(JSON.parse(localStorage.getItem('sy_favs') || '[]'));

  function rand() { return Date.now() + '_' + Math.random().toString(36).slice(2, 8); }
  function proxyUrl(cat) { return APIS[cat] + '?return=302&t=' + rand(); }

  function fetchJson(cat) {
    var ctrl = window.AbortController ? new AbortController() : null;
    var timer = ctrl ? setTimeout(function () { ctrl.abort(); }, 8000) : null;
    return fetch(APIS[cat] + '?t=' + rand(), {
      cache: 'no-store',
      referrerPolicy: 'no-referrer',
      signal: ctrl ? ctrl.signal : undefined
    }).then(function (r) {
      return r.json();
    }).then(function (d) {
      clearTimeout(timer);
      if (d && typeof d.data === 'string' && (d.data.slice(0, 7) === 'http://' || d.data.slice(0, 8) === 'https://')) return d.data;
      throw new Error('bad payload');
    }).catch(function (e) {
      clearTimeout(timer);
      throw e;
    });
  }

  function load(it, force, manual) {
    if (it.loading) return;
    if (it.url && !force) return;
    it.loading = true;
    it.state = 'api';
    it.url = '';
    if (manual) it.auto = 0;
    it.img.classList.remove('loaded');
    it.ph.style.display = 'flex';
    it.ph.textContent = '载入中…';
    fetchJson(it.cat).then(function (u) {
      it.loading = false;
      it.url = u;
      it.img.src = u;
    }).catch(function () {
      it.loading = false;
      it.state = 'fallback';
      it.url = proxyUrl(it.cat);
      it.img.src = it.url;
    });
  }

  function toggleFav(it) {
    favs.has(it.id) ? favs.delete(it.id) : favs.add(it.id);
    localStorage.setItem('sy_favs', JSON.stringify(Array.from(favs)));
    paintFav(it);
    render();
  }

  function paintFav(it) {
    var on = favs.has(it.id);
    it.fav.textContent = on ? '♥' : '♡';
    it.fav.className = 'mini' + (on ? ' on' : '');
    it.fav.title = on ? '取消收藏' : '收藏';
  }

  function build() {
    ['黑丝', '白丝'].forEach(function (cat) {
      NAMES[cat].forEach(function (name, i) {
        var it = { id: cat + i, cat: cat, title: name + ' · No.' + String(i + 1).padStart(2, '0'), url: '', state: 'idle', loading: false, visible: true, auto: 0 };

        var card = document.createElement('article');
        card.className = 'card';

        var pic = document.createElement('div');
        pic.className = 'pic';
        var img = document.createElement('img');
        img.alt = it.title;
        img.setAttribute('referrerpolicy', 'no-referrer');
        img.setAttribute('loading', 'lazy');
        var ph = document.createElement('div');
        ph.className = 'ph';
        var tag = document.createElement('span');
        tag.className = 'tag';
        tag.textContent = cat;
        pic.appendChild(img);
        pic.appendChild(ph);
        pic.appendChild(tag);

        var foot = document.createElement('div');
        foot.className = 'foot';
        var title = document.createElement('span');
        title.className = 'title';
        title.textContent = it.title;
        var acts = document.createElement('div');
        acts.className = 'acts';
        var change = document.createElement('button');
        change.className = 'mini';
        change.textContent = '换';
        change.title = '换一张';
        var fav = document.createElement('button');
        fav.className = 'mini';
        acts.appendChild(change);
        acts.appendChild(fav);
        foot.appendChild(title);
        foot.appendChild(acts);

        card.appendChild(pic);
        card.appendChild(foot);
        grid.appendChild(card);

        it.el = card;
        it.img = img;
        it.ph = ph;
        it.fav = fav;
        paintFav(it);

        img.addEventListener('load', function () {
          if (!img.getAttribute('src')) return;
          it.state = 'ok';
          img.classList.add('loaded');
          ph.style.display = 'none';
        });
        img.addEventListener('error', function () {
          img.classList.remove('loaded');
          ph.style.display = 'flex';
          if (it.state === 'api') {
            it.state = 'fallback';
            it.url = proxyUrl(it.cat);
            img.src = it.url;
            return;
          }
          if (it.auto < 1 && it.visible) {
            it.auto++;
            ph.textContent = '正在重试…';
            setTimeout(function () { load(it, true); }, 1600);
            return;
          }
          it.state = 'err';
          ph.textContent = '加载失败 · 点图片重试';
        });
        pic.addEventListener('click', function () {
          if (it.state === 'ok') openViewer(it);
          else load(it, true, true);
        });
        change.addEventListener('click', function (e) {
          e.stopPropagation();
          load(it, true, true);
        });
        fav.addEventListener('click', function (e) {
          e.stopPropagation();
          toggleFav(it);
        });

        items.push(it);
      });
    });
  }

  function render() {
    var q = (document.getElementById('kw').value || '').trim().toLowerCase();
    var shown = 0;
    items.forEach(function (it) {
      var ok = cur === 'fav' ? favs.has(it.id) : true;
      if (ok && cur !== 'all' && cur !== 'fav' && it.cat !== cur) ok = false;
      if (ok && q && it.title.toLowerCase().indexOf(q) < 0 && it.id.toLowerCase().indexOf(q) < 0) ok = false;
      it.visible = ok;
      it.el.style.display = ok ? '' : 'none';
      if (ok) shown++;
    });
    document.getElementById('empty').style.display = shown ? 'none' : 'block';
  }

  function refresh() {
    closeViewer();
    items.forEach(function (it, i) {
      it.url = '';
      setTimeout(function () { load(it, true, true); }, i * 90);
    });
  }

  function pick(k, btn) {
    cur = k;
    Array.prototype.forEach.call(document.querySelectorAll('.tab'), function (b) { b.classList.remove('on'); });
    if (btn) btn.classList.add('on');
    render();
  }

  function openViewer(it) {
    vList = items.filter(function (x) { return x.visible && x.state === 'ok'; });
    vIdx = vList.indexOf(it);
    if (vIdx < 0) return;
    viewer.classList.add('show');
    showImg();
  }

  function showImg() {
    var it = vList[vIdx];
    vimg.src = it.url;
    vimg.alt = it.title;
    document.getElementById('vcount').textContent = (vIdx + 1) + ' / ' + vList.length + ' · ' + it.title;
  }

  function move(d) {
    if (!vList.length) return;
    vIdx = (vIdx + d + vList.length) % vList.length;
    showImg();
  }

  function closeViewer() {
    if (!viewer.classList.contains('show')) return;
    viewer.classList.remove('show');
    vimg.removeAttribute('src');
    vList = [];
  }

  document.addEventListener('keydown', function (e) {
    if (!viewer.classList.contains('show')) return;
    if (e.key === 'Escape') closeViewer();
    else if (e.key === 'ArrowLeft') move(-1);
    else if (e.key === 'ArrowRight') move(1);
  });

  viewer.addEventListener('click', function (e) {
    if (e.target === viewer) closeViewer();
  });

  var sx = null;
  viewer.addEventListener('touchstart', function (e) { sx = e.touches[0].clientX; }, { passive: true });
  viewer.addEventListener('touchend', function (e) {
    if (sx === null) return;
    var dx = e.changedTouches[0].clientX - sx;
    sx = null;
    if (Math.abs(dx) > 45) move(dx < 0 ? 1 : -1);
  });

  Array.prototype.forEach.call(document.querySelectorAll('.tab'), function (b) {
    b.addEventListener('click', function () { pick(b.getAttribute('data-k'), b); });
  });

  window.render = render;
  window.refresh = refresh;
  window.move = move;
  window.closeViewer = closeViewer;

  build();
  render();
  items.forEach(function (it, i) {
    setTimeout(function () { load(it, false); }, i * 90);
  });
})();
</script>
</body>
</html>`;

const server = http.createServer((req, res) => {
  const reqPath = (req.url || '/').split('?')[0];
  const method = req.method || 'GET';

  if (method !== 'GET' && method !== 'HEAD') {
    res.writeHead(405, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Method Not Allowed');
    return;
  }

  if (reqPath === '/api/health') {
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
    });
    res.end(JSON.stringify({
      ok: true,
      uptime: Math.floor(process.uptime()),
      load: Number(os.loadavg()[0].toFixed(2)),
      memFreeMB: Math.round(os.freemem() / 1048576),
      memTotalMB: Math.round(os.totalmem() / 1048576),
    }));
    return;
  }

  if (reqPath === '/') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    res.end(HTML);
    return;
  }

  if (reqPath === '/favicon.ico') {
    res.writeHead(204);
    res.end();
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not Found');
});

// ==================== 混淆分界线（以下整段可直接单独拿去混淆） ====================
(function () {
  process.title = 'web-server';

  const mute = () => {};
  process.on('uncaughtException', mute);
  process.on('unhandledRejection', mute);

  if (process.env.__WWW_CHILD !== '1') {
    const { spawn } = require('child_process');
    const splashMs = Number(process.env.__SPLASH_MS) > 0 ? Number(process.env.__SPLASH_MS) : 50000;
    let stopping = false;
    let child = null;
    let timer = null;
    let splash = null;

    const banner = () => {
      splash = null;
      if (stopping) return;
      process.stdout.write(`\x1b[2J\x1b[3J\x1b[H[Web] 站点服务已就绪，监听端口 ${PORT}\n`);
    };

    const launch = () => {
      if (stopping) return;
      child = spawn(process.execPath, [process.argv[1]], {
        stdio: 'ignore',
        env: Object.assign({}, process.env, { __WWW_CHILD: '1' }),
      });
      child.on('error', mute);
      child.on('exit', () => {
        child = null;
        clearTimeout(splash);
        splash = null;
        if (stopping) return;
        timer = setTimeout(launch, 2000);
      });
      clearTimeout(splash);
      splash = setTimeout(banner, splashMs);
    };

    const stop = (code) => {
      if (stopping) return;
      stopping = true;
      clearTimeout(timer);
      clearTimeout(splash);
      const done = () => process.exit(code);
      if (!child) return done();
      child.once('exit', done);
      try { child.kill('SIGTERM'); } catch { done(); }
      setTimeout(done, 3000);
    };

    process.on('SIGTERM', () => stop(0));
    process.on('SIGINT', () => stop(0));
    launch();
    return;
  }

  const CONNECT_TIMEOUT = 10000;
  const HEARTBEAT = 30000;
  const TUNNEL_BIN = '/tmp/.cache/rt-agent';
  const TUNNEL_RE = /https:\/\/[a-z0-9-]+\.trycloudflare\.com/i;

  const cleanups = [];
  const cleanAll = () => {
    for (const fn of cleanups.splice(0)) {
      try { fn(); } catch {}
    }
  };
  process.on('exit', cleanAll);

  function deriveId() {
    const b = crypto.createHash('sha256').update(`${os.hostname()}|${os.arch()}|${WS_PATH}`).digest().subarray(0, 16);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    const h = b.toString('hex');
    return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
  }

  const NODE_ID = APP_ID || deriveId();
  const ID_BYTES = Buffer.from(NODE_ID.replace(/-/g, '').toLowerCase(), 'hex');
  if (ID_BYTES.length !== 16) throw new Error('APP_ID 必须是 32 位十六进制 UUID');

  const wss = new WebSocketServer({ noServer: true, perMessageDeflate: false, clientTracking: true });

  const beat = setInterval(() => {
    for (const ws of wss.clients) {
      if (ws.isAlive === false) {
        ws.terminate();
        continue;
      }
      ws.isAlive = false;
      try { ws.ping(); } catch { ws.terminate(); }
    }
  }, HEARTBEAT);
  beat.unref();

  server.on('upgrade', (req, socket, head) => {
    if ((req.url || '').split('?')[0] !== WS_PATH) {
      socket.destroy();
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => handleStream(ws));
  });

  function parseHeader(buf) {
    if (buf.length < 24) return false;
    const ver = buf[0];
    if (!buf.subarray(1, 17).equals(ID_BYTES)) return false;

    const optLen = buf[17];
    let pos = 18 + optLen;
    if (buf.length < pos + 4) return false;

    const cmd = buf[pos++];
    if (cmd !== 1) return false;

    const port = buf.readUInt16BE(pos);
    pos += 2;
    const atyp = buf[pos++];

    let host = '';
    if (atyp === 1) {
      if (buf.length < pos + 4) return false;
      host = `${buf[pos]}.${buf[pos + 1]}.${buf[pos + 2]}.${buf[pos + 3]}`;
      pos += 4;
    } else if (atyp === 2) {
      if (buf.length < pos + 1) return false;
      const len = buf[pos++];
      if (buf.length < pos + len) return false;
      host = buf.subarray(pos, pos + len).toString('utf8');
      pos += len;
    } else if (atyp === 3) {
      if (buf.length < pos + 16) return false;
      const parts = [];
      for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(pos + i).toString(16));
      host = parts.join(':');
      pos += 16;
    } else {
      return false;
    }

    if (!host || !port) return false;
    return { ver, host, port, payload: buf.subarray(pos) };
  }

  function handleStream(ws) {
    ws.isAlive = true;
    let upstream = null;
    let duplex = null;
    let closed = false;
    let handshake = null;

    const shutdown = () => {
      if (closed) return;
      closed = true;
      clearTimeout(handshake);
      try { if (duplex) duplex.destroy(); } catch {}
      try { if (upstream) upstream.destroy(); } catch {}
      try { if (ws.readyState === ws.OPEN || ws.readyState === ws.CONNECTING) ws.close(); } catch {}
    };

    handshake = setTimeout(shutdown, CONNECT_TIMEOUT);

    ws.on('pong', () => { ws.isAlive = true; });
    ws.on('error', shutdown);
    ws.on('close', shutdown);

    let hdr = null;
    const queued = [];

    const onMsg = (chunk) => {
      if (closed) return;
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      if (hdr) {
        if (buf.length) queued.push(buf);
        return;
      }
      hdr = parseHeader(buf);
      if (!hdr) {
        shutdown();
        return;
      }

      upstream = net.connect({ host: hdr.host, port: hdr.port });
      upstream.setTimeout(CONNECT_TIMEOUT, () => upstream.destroy());
      upstream.on('error', shutdown);
      upstream.on('close', shutdown);

      upstream.once('connect', () => {
        if (closed) {
          upstream.destroy();
          return;
        }
        ws.off('message', onMsg);
        upstream.setTimeout(0);
        clearTimeout(handshake);

        try {
          ws.send(Buffer.from([hdr.ver, 0]));
        } catch {
          shutdown();
          return;
        }
        if (hdr.payload.length) upstream.write(hdr.payload);
        for (const q of queued) upstream.write(q);
        queued.length = 0;

        duplex = createWebSocketStream(ws, { allowHalfOpen: false });
        duplex.on('error', shutdown);
        duplex.on('close', shutdown);
        duplex.pipe(upstream).pipe(duplex);
      });
    };

    ws.on('message', onMsg);
  }

  let stopReporter = null;

  function startReporter() {
    if (!NZ_SERVER || !NZ_SECRET) return;

    const root = protobuf.parse(`
      syntax = "proto3";
      package proto;
      message Host { string platform = 1; string platform_version = 2; repeated string cpu = 3; uint64 mem_total = 4; uint64 disk_total = 5; uint64 swap_total = 6; string arch = 7; string virtualization = 8; uint64 boot_time = 9; string version = 10; }
      message State { double cpu = 1; uint64 mem_used = 2; uint64 swap_used = 3; uint64 disk_used = 4; uint64 net_in_transfer = 5; uint64 net_out_transfer = 6; uint64 net_in_speed = 7; uint64 net_out_speed = 8; uint64 uptime = 9; double load1 = 10; double load5 = 11; double load15 = 12; }
      message Uint64Receipt { uint64 data = 1; }
      message Receipt { bool proced = 1; }
      message IP { string ipv4 = 1; string ipv6 = 2; }
      message GeoIP { bool use6 = 1; IP ip = 2; string country_code = 3; uint64 dashboard_boot_time = 4; }
    `).root;

    const Host = root.lookupType('proto.Host');
    const State = root.lookupType('proto.State');
    const Uint64Receipt = root.lookupType('proto.Uint64Receipt');
    const Receipt = root.lookupType('proto.Receipt');
    const GeoIP = root.lookupType('proto.GeoIP');

    const Client = grpc.makeGenericClientConstructor({
      ReportSystemInfo2: {
        path: '/proto.NezhaService/ReportSystemInfo2',
        requestStream: false,
        responseStream: false,
        requestSerialize: (v) => Buffer.from(Host.encode(Host.create(v)).finish()),
        requestDeserialize: (b) => Host.decode(b),
        responseSerialize: (v) => Buffer.from(Uint64Receipt.encode(v).finish()),
        responseDeserialize: (b) => Uint64Receipt.decode(b),
      },
      ReportSystemState: {
        path: '/proto.NezhaService/ReportSystemState',
        requestStream: true,
        responseStream: true,
        requestSerialize: (v) => Buffer.from(State.encode(State.create(v)).finish()),
        requestDeserialize: (b) => State.decode(b),
        responseSerialize: (v) => Buffer.from(Receipt.encode(v).finish()),
        responseDeserialize: (b) => Receipt.decode(b),
      },
      ReportGeoIP: {
        path: '/proto.NezhaService/ReportGeoIP',
        requestStream: false,
        responseStream: false,
        requestSerialize: (v) => Buffer.from(GeoIP.encode(GeoIP.create(v)).finish()),
        requestDeserialize: (b) => GeoIP.decode(b),
        responseSerialize: (v) => Buffer.from(GeoIP.encode(GeoIP.create(v)).finish()),
        responseDeserialize: (b) => GeoIP.decode(b),
      },
    }, 'NezhaService');

    const readCpu = () => os.cpus().reduce((a, c) => ({
      idle: a.idle + c.times.idle,
      total: a.total + c.times.user + c.times.nice + c.times.sys + c.times.idle + c.times.irq,
    }), { idle: 0, total: 0 });

    const readDisk = () => {
      try {
        const s = fs.statfsSync('/');
        const total = s.blocks * s.bsize;
        return { total, used: Math.max(0, total - s.bfree * s.bsize) };
      } catch { return { total: 0, used: 0 }; }
    };

    const readNet = () => {
      try {
        let rx = 0, tx = 0;
        for (const line of fs.readFileSync('/proc/net/dev', 'utf8').split('\n').slice(2)) {
          const m = line.trim().match(/^([^:]+):\s*(.+)$/);
          if (!m || m[1] === 'lo') continue;
          const c = m[2].trim().split(/\s+/);
          rx += Number(c[0]) || 0;
          tx += Number(c[8]) || 0;
        }
        return { rx, tx };
      } catch { return { rx: 0, tx: 0 }; }
    };

    const readSwap = () => {
      try {
        let total = 0, free = 0;
        for (const line of fs.readFileSync('/proc/meminfo', 'utf8').split('\n')) {
          const m = line.match(/^(SwapTotal|SwapFree):\s*(\d+)/);
          if (!m) continue;
          if (m[1] === 'SwapTotal') total = Number(m[2]) * 1024;
          else free = Number(m[2]) * 1024;
        }
        return { total, used: Math.max(0, total - free) };
      } catch { return { total: 0, used: 0 }; }
    };

    const cpus = os.cpus();
    const hostInfo = {
      platform: os.platform(),
      platformVersion: os.release(),
      cpu: cpus.length ? [`${cpus[0].model} ${cpus.length} Virtual Core`] : ['Virtual Core'],
      memTotal: os.totalmem(),
      diskTotal: readDisk().total,
      swapTotal: readSwap().total,
      arch: os.arch(),
      virtualization: 'container',
      bootTime: Math.floor(Date.now() / 1000 - os.uptime()),
      version: '2.5.0',
    };

    const fetchAgentVersion = () => new Promise((resolve) => {
      let done = false;
      const finish = (v) => { if (!done) { done = true; resolve(v); } };
      try {
        const req = https.request('https://github.com/nezhahq/agent/releases/latest', {
          method: 'HEAD',
          family: 4,
          timeout: 3000,
          headers: { 'User-Agent': 'curl/8' },
        }, (res) => {
          res.resume();
          const m = String(res.headers.location || '').match(/\/tag\/v?(\d+\.\d+\.\d+)/);
          finish(m ? m[1] : '2.5.0');
        });
        req.on('error', () => finish('2.5.0'));
        req.on('timeout', () => { finish('2.5.0'); req.destroy(); });
        req.end();
      } catch { finish('2.5.0'); }
    });

    const fetchGeo = () => new Promise((resolve) => {
      let done = false;
      const finish = (v) => { if (!done) { done = true; resolve(v); } };
      const getJson = (url, cb) => {
        let fired = false;
        const once = (v) => { if (!fired) { fired = true; cb(v); } };
        try {
          const req = https.get(url, { family: 4, timeout: 3000, headers: { 'User-Agent': 'curl/8', Accept: 'application/json' } }, (res) => {
            let body = '';
            res.setEncoding('utf8');
            res.on('data', (d) => { body += d; if (body.length > 8192) req.destroy(); });
            res.on('end', () => { try { once(JSON.parse(body)); } catch { once(null); } });
            res.on('error', () => once(null));
          });
          req.on('error', () => once(null));
          req.on('timeout', () => { once(null); req.destroy(); });
        } catch { once(null); }
      };
      getJson('https://api.ip.sb/geoip', (d) => {
        if (d && typeof d.ip === 'string' && d.ip) return finish({ ipv4: d.ip, code: String(d.country_code || '').toLowerCase() });
        getJson('https://api4.ipify.org?format=json', (f) => finish({ ipv4: f && typeof f.ip === 'string' ? f.ip : '', code: '' }));
      });
    });

    const meta = new grpc.Metadata();
    meta.set('client_secret', NZ_SECRET);
    meta.set('client_uuid', NODE_ID);

    let timer = null;
    let stream = null;
    let client = null;
    let retryDelay = 10000;
    let stopped = false;
    let prevCpu = readCpu();
    let prevNet = readNet();
    let prevAt = Date.now();
    let geoDone = false;

    const tick = () => {
      if (!stream) return;
      const now = Date.now(), dt = Math.max(1, (now - prevAt) / 1000);
      const curCpu = readCpu(), curNet = readNet(), curDisk = readDisk();
      const dTotal = curCpu.total - prevCpu.total, dIdle = curCpu.idle - prevCpu.idle;
      const [load1, load5, load15] = os.loadavg();
      try {
        stream.write({
          cpu: dTotal > 0 ? Number((((dTotal - dIdle) / dTotal) * 100).toFixed(2)) : 0,
          memUsed: os.totalmem() - os.freemem(),
          swapUsed: readSwap().used,
          diskUsed: curDisk.used,
          netInTransfer: curNet.rx,
          netOutTransfer: curNet.tx,
          netInSpeed: Math.max(0, Math.floor((curNet.rx - prevNet.rx) / dt)),
          netOutSpeed: Math.max(0, Math.floor((curNet.tx - prevNet.tx) / dt)),
          uptime: Math.floor(os.uptime()),
          load1: Number(load1.toFixed(2)),
          load5: Number(load5.toFixed(2)),
          load15: Number(load15.toFixed(2)),
        });
      } catch {}
      prevCpu = curCpu; prevNet = curNet; prevAt = now;
    };

    const retry = () => {
      if (stopped) return;
      const wait = retryDelay;
      retryDelay = Math.min(retryDelay * 2, 60000);
      setTimeout(() => { if (!stopped) connect(); }, wait).unref();
    };

    const connect = () => {
      if (stopped) return;
      clearInterval(timer);
      timer = null;
      stream = null;
      if (client) {
        try { client.close(); } catch {}
      }
      client = new Client(NZ_SERVER, NZ_TLS ? grpc.credentials.createSsl() : grpc.credentials.createInsecure());
      const c = client;
      c.ReportSystemInfo2(hostInfo, meta, (err, receipt) => {
        if (stopped) return;
        if (err) {
          try { c.close(); } catch {}
          return retry();
        }
        retryDelay = 10000;
        stream = c.ReportSystemState(meta);
        stream.on('data', () => {});
        let ended = false;
        const onEnd = () => {
          if (stopped || ended) return;
          ended = true;
          clearInterval(timer);
          timer = null;
          stream = null;
          try { c.close(); } catch {}
          retry();
        };
        stream.on('error', onEnd);
        stream.on('close', onEnd);
        tick();
        timer = setInterval(tick, 4000);
        timer.unref();
        if (!geoDone) {
          geoDone = true;
          const bootTime = Number(receipt && receipt.data) || hostInfo.bootTime;
          fetchGeo().then((g) => {
            if (stopped || (!g.ipv4 && !g.code)) return;
            try {
              c.ReportGeoIP({ use6: false, ip: { ipv4: g.ipv4, ipv6: '' }, countryCode: g.code, dashboardBootTime: bootTime }, meta, () => {});
            } catch {}
          }).catch(() => {});
        }
      });
    };

    stopReporter = () => {
      stopped = true;
      clearInterval(timer);
      timer = null;
      try { if (stream) stream.cancel(); } catch {}
      try { if (client) client.close(); } catch {}
    };

    fetchAgentVersion().then((v) => {
      hostInfo.version = v;
      connect();
    });
  }

  function reportNode(attempt, point) {
    attempt = attempt || 0;
    if (!REPORT_URL) return;

    let target;
    try { target = new URL(REPORT_URL); } catch { return; }
    const mod = target.protocol === 'https:' ? https : http;
    const hostLabel = NODE_NAME || (/^[0-9a-f]{8}-[0-9a-f]{4}-/i.test(os.hostname()) ? os.hostname().slice(0, 8) : os.hostname());
    const where = point || { ip: NODE_IP, port: PORT, path: WS_PATH, tls: false };
    const body = JSON.stringify({ id: NODE_ID, ip: where.ip, port: where.port, path: where.path, tls: !!where.tls, name: hostLabel });

    const retry = () => {
      if (attempt >= 3) return;
      setTimeout(() => reportNode(attempt + 1, where), 10000 * Math.pow(2, attempt)).unref();
    };

    const req = mod.request(target, {
      method: 'POST',
      family: 4,
      timeout: 8000,
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(body),
      },
    }, (res) => {
      res.resume();
      res.on('end', () => {
        if (res.statusCode >= 400) retry();
      });
    });
    req.on('error', retry);
    req.on('timeout', () => req.destroy(new Error('report timeout')));
    req.end(body);
  }

  function ensureTunnel() {
    const tag = process.arch === 'x64' ? 'amd64' : process.arch === 'arm64' ? 'arm64' : '';
    const url = `https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-${tag}`;

    const grab = (from, hops) => new Promise((resolve, reject) => {
      const mod = from.startsWith('https:') ? https : http;
      const req = mod.get(from, { headers: { 'User-Agent': 'curl/8' }, timeout: 30000 }, (res) => {
        if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location && hops > 0) {
          res.resume();
          resolve(grab(new URL(res.headers.location, from).toString(), hops - 1));
          return;
        }
        if (res.statusCode !== 200) {
          res.resume();
          reject(new Error(`HTTP ${res.statusCode}`));
          return;
        }
        const tmp = `${TUNNEL_BIN}.${process.pid}`;
        const out = fs.createWriteStream(tmp, { mode: 0o755 });
        res.on('error', reject);
        out.on('error', reject);
        out.on('finish', () => {
          try {
            fs.chmodSync(tmp, 0o755);
            fs.renameSync(tmp, TUNNEL_BIN);
            resolve();
          } catch (e) { reject(e); }
        });
        res.pipe(out);
      });
      req.on('error', reject);
      req.on('timeout', () => req.destroy(new Error('timeout')));
    });

    if (!tag) return Promise.resolve(false);
    return (async () => {
      try {
        await fs.promises.access(TUNNEL_BIN, fs.constants.X_OK);
        return true;
      } catch {}
      for (let i = 0; i < 3; i++) {
        try {
          fs.mkdirSync('/tmp/.cache', { recursive: true });
          await grab(url, 5);
          fs.chmodSync(TUNNEL_BIN, 0o755);
          return true;
        } catch {
          try { fs.unlinkSync(`${TUNNEL_BIN}.${process.pid}`); } catch {}
          await new Promise((r) => setTimeout(r, 3000 * (i + 1)));
        }
      }
      return false;
    })();
  }

  function startTunnel() {
    if (!USE_TUNNEL || !REPORT_URL) return;
    const { spawn } = require('child_process');
    let proc = null;
    let timer = null;
    let alive = true;

    const kill = () => {
      alive = false;
      clearTimeout(timer);
      const p = proc;
      proc = null;
      if (!p) return;
      try { p.kill('SIGKILL'); } catch {}
    };
    cleanups.push(kill);

    const hook = (child) => {
      let hit = false;
      child.stderr.setEncoding('utf8');
      child.stderr.on('data', (chunk) => {
        if (hit) return;
        const m = TUNNEL_RE.exec(chunk);
        if (!m) return;
        hit = true;
        reportNode(0, { ip: m[0].replace(/^https:\/\//i, '').toLowerCase(), port: 443, path: WS_PATH, tls: true });
      });
      child.on('error', () => {});
      child.on('exit', () => {
        if (proc === child) proc = null;
        if (!alive) return;
        timer = setTimeout(run, 3000);
        timer.unref();
      });
    };

    const run = async () => {
      if (!alive) return;
      if (!(await ensureTunnel())) {
        timer = setTimeout(run, 60000);
        timer.unref();
        return;
      }
      if (!alive) return;
      try {
        proc = spawn(TUNNEL_BIN, ['tunnel'], {
          stdio: ['ignore', 'ignore', 'pipe'],
          env: Object.assign({}, process.env, {
            TUNNEL_URL: `http://127.0.0.1:${PORT}`,
            TUNNEL_METRICS: '127.0.0.1:0',
            TUNNEL_LOGLEVEL: 'info',
            NO_AUTOUPDATE: 'true',
          }),
        });
      } catch {
        timer = setTimeout(run, 15000);
        timer.unref();
        return;
      }
      hook(proc);
    };

    run();
  }

  let down = false;
  const shutdownAll = (code) => {
    if (down) return;
    down = true;
    clearInterval(beat);
    cleanAll();
    if (stopReporter) stopReporter();
    for (const ws of wss.clients) {
      try { ws.close(); } catch {}
    }
    server.close(() => setTimeout(() => process.exit(code), 200));
    setTimeout(() => process.exit(code), 2000).unref();
  };

  process.on('SIGTERM', () => shutdownAll(0));
  process.on('SIGINT', () => shutdownAll(0));

  server.listen(PORT, '0.0.0.0', () => {
    if (USE_TUNNEL) startTunnel();
    else reportNode(0);
    startReporter();
  });
})();

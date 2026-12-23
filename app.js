/* Aux - one speaker, everyone's queue.
   The host device is the only place audio plays. Guests join with a room code
   and send play/pause/skip/queue commands over a shared realtime channel. */
(() => {
'use strict';

const app = document.getElementById('app');
const ALPHA = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const BROKERS = [
  'wss://broker.emqx.io:8084/mqtt',
  'wss://broker.hivemq.com:8884/mqtt',
  'wss://test.mosquitto.org:8081'
];

/* ---------------- tiny helpers ---------------- */
const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c =>
  ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const fmt = t => {
  t = Math.max(0, Math.floor(Number(t) || 0));
  const m = Math.floor(t / 60), s = t % 60;
  return m + ':' + String(s).padStart(2, '0');
};
function rid(n) {
  const a = new Uint8Array(n); crypto.getRandomValues(a);
  let s = ''; for (let i = 0; i < n; i++) s += ALPHA[a[i] % ALPHA.length];
  return s;
}
const store = {
  get: (k, d) => { try { const v = localStorage.getItem(k); return v == null ? d : v; } catch (e) { return d; } },
  set: (k, v) => { try { localStorage.setItem(k, v); } catch (e) {} },
  del: k => { try { localStorage.removeItem(k); } catch (e) {} }
};
function toast(msg, ms) {
  const old = document.querySelector('.toast'); if (old) old.remove();
  const el = document.createElement('div');
  el.className = 'toast'; el.textContent = msg;
  document.body.appendChild(el);
  clearTimeout(toast._t);
  toast._t = setTimeout(() => el.remove(), ms || 2600);
}
const ICON = {
  play: '<svg viewBox="0 0 24 24"><path d="M8 5.14v13.72c0 .8.87 1.3 1.56.9l10.8-6.86a1.05 1.05 0 0 0 0-1.8L9.56 4.24A1.05 1.05 0 0 0 8 5.14Z"/></svg>',
  pause: '<svg viewBox="0 0 24 24"><path d="M7 4h3.5v16H7zM13.5 4H17v16h-3.5z"/></svg>',
  next: '<svg viewBox="0 0 24 24"><path d="M6 5.2v13.6c0 .83.9 1.35 1.62.93l10.1-6.8a1.1 1.1 0 0 0 0-1.86L7.62 4.27A1.1 1.1 0 0 0 6 5.2Z"/><rect x="17.4" y="4" width="2.4" height="16" rx="1"/></svg>',
  prev: '<svg viewBox="0 0 24 24"><path d="M18 5.2v13.6c0 .83-.9 1.35-1.62.93l-10.1-6.8a1.1 1.1 0 0 1 0-1.86l10.1-6.8A1.1 1.1 0 0 1 18 5.2Z"/><rect x="4.2" y="4" width="2.4" height="16" rx="1"/></svg>',
  vol: '<svg viewBox="0 0 24 24"><path d="M4 9h3.2L12 5v14L7.2 15H4z"/><path d="M15.5 8.5a5 5 0 0 1 0 7 1 1 0 1 1-1.4-1.4 3 3 0 0 0 0-4.2 1 1 0 0 1 1.4-1.4Z"/></svg>',
  add: '<svg viewBox="0 0 24 24"><path d="M11 5h2v6h6v2h-6v6h-2v-6H5v-2h6z"/></svg>',
  x: '<svg viewBox="0 0 24 24"><path d="M6.4 5 12 10.6 17.6 5 19 6.4 13.4 12 19 17.6 17.6 19 12 13.4 6.4 19 5 17.6 10.6 12 5 6.4z"/></svg>',
  copy: '<svg viewBox="0 0 24 24"><path d="M9 3h9a2 2 0 0 1 2 2v11h-2V5H9z"/><path d="M5 7h9a2 2 0 0 1 2 2v10a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2Z"/></svg>'
};

/* ---------------- device identity ---------------- */
if (!store.get('aux_id')) store.set('aux_id', rid(12));
const me = { id: store.get('aux_id'), name: store.get('aux_name', '') };
if (!me.name) me.name = 'Guest ' + me.id.slice(-2).toUpperCase();

/* ---------------- app state ---------------- */
const S = {
  code: null,
  role: null,          // 'host' | 'guest'
  brokerIdx: 0,
  connected: false,
  state: null,         // last state published by the host
  anchorPos: 0,        // guest-side playback anchor
  anchorAt: 0,
  lastStateAt: 0,
  tab: 'queue',
  results: null,
  searching: false,
  query: '',
  dragging: false,
  guests: new Map(),
  cmdSeen: new Set(),
  queue: [],
  qi: -1,
  playing: false,
  vol: Number(store.get('aux_vol', '85')),
  yt: null,
  ytReady: false,
  playerBlocked: false,
  hostName: store.get('aux_name', '') || 'Host',
  tick: 0
};

const T = part => 'aux/v1/' + S.code + '/' + part;
const roomLink = () => location.origin + location.pathname + '#/r/' + S.code;

/* ---------------- transport (MQTT over WSS) ---------------- */
let client = null;
let onConnectHook = null;

let mqttLoading = false;
function ensureMqtt(cb) {
  if (typeof mqtt !== 'undefined') return cb();
  if (mqttLoading) { setTimeout(() => ensureMqtt(cb), 250); return; }
  mqttLoading = true;
  const s = document.createElement('script');
  s.src = 'https://cdn.jsdelivr.net/npm/mqtt@4.3.7/dist/mqtt.min.js';
  s.onload = () => { mqttLoading = false; cb(); };
  s.onerror = () => { mqttLoading = false; toast('Could not load the realtime library. Check the connection'); };
  document.head.appendChild(s);
}
function connectTransport() {
  ensureMqtt(openConnection);
}
function openConnection() {
  const url = BROKERS[S.brokerIdx % BROKERS.length];
  try { if (client) { client.end(true); } } catch (e) {}
  client = mqtt.connect(url, {
    clientId: 'aux_' + me.id.slice(0, 8) + '_' + rid(4).toLowerCase(),
    clean: true, keepalive: 30, reconnectPeriod: 0, connectTimeout: 9000
  });
  client.on('connect', () => {
    S.connected = true;
    updateStatus();
    if (onConnectHook) onConnectHook();
  });
  client.on('close', () => {
    if (!S.connected) return retry();
    S.connected = false; updateStatus();
    retry();
  });
  client.on('error', () => {});
  client.on('message', (topic, payload) => {
    let msg; try { msg = JSON.parse(payload.toString()); } catch (e) { return; }
    handleMessage(topic, msg);
  });
}
let retryTimer = null;
function retry() {
  if (retryTimer) return;
  retryTimer = setTimeout(() => {
    retryTimer = null;
    S.brokerIdx++;
    connectTransport();
  }, 1800);
}
function sub(topic) { try { client && client.subscribe(topic, { qos: 0 }); } catch (e) {} }
function pub(topic, obj, retain) {
  try { client && client.publish(topic, JSON.stringify(obj), { qos: 0, retain: !!retain }); } catch (e) {}
}

/* ---------------- routing ---------------- */
function route() {
  const h = location.hash || '#/';
  const m = h.match(/^#\/([hr])\/([A-Za-z0-9]{3,8})$/);
  if (!m) { S.code = null; S.role = null; renderHome(); return; }
  const code = m[2].toUpperCase();
  const hostClaim = m[1] === 'h' && store.get('aux_host_' + code) === '1';
  S.code = code;
  S.role = hostClaim ? 'host' : 'guest';
  if (S.role === 'host' && !S.hostName) S.hostName = 'Host';
  enterRoom();
}
window.addEventListener('hashchange', route);

function startRoom() {
  const code = rid(4);
  store.set('aux_host_' + code, '1');
  if (me.name) { S.hostName = me.name; }
  location.hash = '#/h/' + code;
}
function joinRoom(raw) {
  const code = String(raw || '').trim().toUpperCase().replace(/[^A-Z0-9]/g, '');
  if (code.length < 3) { toast('Enter the 4-letter room code'); return; }
  location.hash = '#/r/' + code;
}

/* ---------------- host playback engine (YouTube IFrame) ---------------- */
function loadYT(cb) {
  if (window.YT && window.YT.Player) return cb();
  const prev = window.onYouTubeIframeAPIReady;
  window.onYouTubeIframeAPIReady = () => { if (prev) try { prev(); } catch (e) {} cb(); };
  if (!document.querySelector('script[src*="iframe_api"]')) {
    const s = document.createElement('script');
    s.src = 'https://www.youtube.com/iframe_api';
    document.head.appendChild(s);
  }
}
function ensurePlayer() {
  if (S.role !== 'host') return;
  if (!document.getElementById('ytplayer')) return;
  loadYT(() => {
    if (S.yt) return;
    S.yt = new YT.Player('ytplayer', {
      width: '100%', height: '100%',
      playerVars: { playsinline: 1, controls: 1, rel: 0, modestbranding: 1, origin: location.origin, fs: 0 },
      events: {
        onReady: () => {
          S.ytReady = true;
          S.yt.setVolume(S.vol);
          const cur = current();
          if (cur) { S.yt.cueVideoById(cur.id); }
          updateControls(); updateNowPlaying();
        },
        onStateChange: e => {
          const st = e.data;
          if (st === 1) { S.playing = true; S.playerBlocked = false; publishState(); }
          else if (st === 2) { S.playing = false; publishState(); }
          else if (st === 0) { hostNext(true); }
          updateControls();
        },
        onError: () => { toast('That track would not play, skipping'); hostNext(true); }
      }
    });
  });
}
const current = () => (S.qi >= 0 && S.qi < S.queue.length) ? S.queue[S.qi] : null;

function hostPlay() {
  const t = current(); if (!t) return;
  if (!S.yt || !S.ytReady) { ensurePlayer(); toast('Player is still loading'); return; }
  if (S.yt.getVideoData && S.yt.getVideoData().video_id !== t.id) S.yt.loadVideoById(t.id);
  S.pausedPos = null;
  S.playing = true;
  attemptPlay(0);
  updateControls(); publishState();
}
/* iOS Safari will not start audio for a remote playVideo. Try, in order:
   1. plain play on the live player, 2. cue then play, 3. play muted and unmute
   once it is actually rolling. Whatever fails, the host gets a visible prompt. */
function attemptPlay(step) {
  if (!S.yt || !S.ytReady || !S.yt.getPlayerState) return;
  const rolling = () => { const st = S.yt.getPlayerState(); return st === 1 || st === 3; };
  const done = ok => {
    if (ok) { S.playing = true; S.playerBlocked = false; }
    else { S.playing = false; S.playerBlocked = true; }
    updateControls(); publishState();
  };
  if (step === 0) {
    S.yt.playVideo();
  } else if (step === 1) {
    const t = current();
    if (!t) return;
    S.yt.cueVideoById(t.id);
    S.yt.playVideo();
  } else if (step === 2) {
    try { S.yt.mute(); } catch (e) {}
    S.yt.playVideo();
    setTimeout(() => {
      if (rolling()) {
        try { S.yt.unMute(); S.yt.setVolume(S.vol); } catch (e) {}
        done(true);
        if (S.yt.isMuted && S.yt.isMuted()) toast('Tap the video once if you hear nothing');
      } else {
        done(false);
        toast('Tap the video on this device to start the sound');
      }
    }, 900);
    return;
  }
  setTimeout(() => {
    if (rolling()) { done(true); return; }
    if (step < 2) { attemptPlay(step + 1); return; }
    done(false);
    toast('Tap the video on this device to start the sound');
  }, 1300);
}
function verifyPlayback() {
  setTimeout(() => {
    if (!S.yt || !S.ytReady || !S.yt.getPlayerState) return;
    const st = S.yt.getPlayerState();
    if (st === 1 || st === 3) { S.playing = true; S.playerBlocked = false; }
    else if (st === 5 || st === -1 || st === 2) {
      S.playing = false;
      if (st !== 2) { S.playerBlocked = true; toast('Tap play on the host device to start the sound'); }
    }
    updateControls(); publishState();
  }, 1800);
}
function hostPause() {
  S.pausedPos = hostPos();
  if (S.yt && S.ytReady) S.yt.pauseVideo();
  S.playing = false; updateControls(); publishState();
}
function hostSetIndex(i, autoplay) {
  if (i < 0 || i >= S.queue.length) return;
  S.qi = i;
  const t = S.queue[S.qi];
  if (S.yt && S.ytReady) {
    if (autoplay !== false) { S.yt.loadVideoById(t.id); S.playing = true; attemptPlay(0); }
    else { S.yt.cueVideoById(t.id); S.playing = false; }
  }
  saveQueue(); updateNowPlaying(); updateQueue(); updateControls(); publishState();
}
function hostNext(auto) {
  if (!S.queue.length) return;
  if (S.qi + 1 < S.queue.length) return hostSetIndex(S.qi + 1, true);
  if (auto) { S.qi = S.queue.length - 1; S.playing = false; updateControls(); publishState(); }
}
function hostPrev() {
  if (S.qi > 0) return hostSetIndex(S.qi - 1, true);
  if (S.yt && S.ytReady) S.yt.seekTo(0, true);
}
function hostSeek(sec) {
  if (S.yt && S.ytReady) S.yt.seekTo(Math.max(0, sec), true);
  S.pausedPos = Math.max(0, sec);
  publishState();
}
function hostVolume(v) {
  S.vol = Math.max(0, Math.min(100, Math.round(v)));
  store.set('aux_vol', String(S.vol));
  if (S.yt && S.ytReady) S.yt.setVolume(S.vol);
  updateVol(); publishState();
}
function saveQueue() {
  if (S.role !== 'host') return;
  try { store.set('aux_q_' + S.code, JSON.stringify({ q: S.queue, i: S.qi })); } catch (e) {}
}
function loadQueue() {
  try {
    const raw = store.get('aux_q_' + S.code, '');
    if (!raw) return;
    const j = JSON.parse(raw);
    if (j && Array.isArray(j.q)) { S.queue = j.q.slice(0, 100); S.qi = Number(j.i) || 0; }
  } catch (e) {}
}

/* ---------------- host state ---------------- */
function hostPos() {
  try { if (S.yt && S.ytReady && S.yt.getCurrentTime) return S.yt.getCurrentTime() || 0; } catch (e) {}
  return 0;
}
function publishState() {
  if (S.role !== 'host' || !client || !S.connected) return;
  const t = current();
  const liveDur = Math.round(ytDuration());
  if (t && liveDur && !t.dur) { t.dur = liveDur; }
  const now = Date.now();
  const guests = [];
  for (const [id, g] of S.guests) {
    if (now - g.at < 60000) guests.push({ id: id, name: g.name, role: g.role });
  }
  const st = {
    v: 1,
    hostId: me.id,
    hostName: S.hostName || 'Host',
    playing: !!S.playing,
    pos: S.playing ? hostPos() : (S.pausedPos != null ? S.pausedPos : hostPos()),
    at: now,
    qi: S.qi,
    queue: S.queue.map(t0 => ({ id: t0.id, title: t0.title, artist: t0.artist, dur: t0.dur })),
    track: t ? { id: t.id, title: t.title, artist: t.artist, dur: t.dur || liveDur || 0 } : null,
    vol: S.vol,
    guests: guests,
    blocked: !!S.playerBlocked
  };
  pub(T('state'), st, true);
  S.lastPublish = now;
}
function trackEndedPos() { try { return S.yt && S.yt.getDuration ? S.yt.getDuration() : 0; } catch (e) { return 0; } }

/* ---------------- messages ---------------- */
function handleMessage(topic, msg) {
  if (!msg || typeof msg !== 'object') return;
  if (S.role === 'host') {
    if (topic === T('cmd')) hostHandleCommand(msg);
    else if (topic === T('presence')) {
      if (!msg.id || msg.id === me.id) return;
      S.guests.set(msg.id, { name: msg.name || 'Guest', role: msg.role || 'guest', at: Date.now() });
      updateStatus();
    }
  } else {
    if (topic === T('state')) {
      S.state = msg;
      S.lastStateAt = Date.now();
      if (msg.playing) { S.anchorPos = Number(msg.pos) || 0; S.anchorAt = performance.now(); }
      updateNowPlaying(); updateQueue(); updateControls(); updateStatus(); updateVol();
    } else if (topic === T('presence')) {
      if (!msg.id || msg.id === me.id) return;
      S.guests.set(msg.id, { name: msg.name || 'Guest', role: msg.role || 'guest', at: Date.now() });
      updateStatus();
    }
  }
}

function hostHandleCommand(c) {
  if (!c || !c.type) return;
  if (c.id) { if (S.cmdSeen.has(c.id)) return; S.cmdSeen.add(c.id); if (S.cmdSeen.size > 300) S.cmdSeen = new Set(Array.from(S.cmdSeen).slice(-150)); }
  if (c.from) {
    const g = S.guests.get(c.from);
    if (g) g.at = Date.now();
    else S.guests.set(c.from, { name: c.name || 'Guest', role: 'guest', at: Date.now() });
  }
  const t = current();
  switch (c.type) {
    case 'play': hostPlay(); break;
    case 'pause': hostPause(); break;
    case 'toggle': (S.playing ? hostPause() : hostPlay()); break;
    case 'next': hostNext(); break;
    case 'prev': hostPrev(); break;
    case 'seek': hostSeek(Number(c.sec) || 0); break;
    case 'jump': hostSetIndex(Number(c.i), true); break;
    case 'vol': hostVolume(Number(c.v)); break;
    case 'add':
      if (c.track && c.track.id) {
        addTrack(c.track, false);
        if (!t) hostSetIndex(S.queue.length - 1, true);
      }
      break;
    case 'playNow':
      if (c.track && c.track.id) { addTrack(c.track, false); hostSetIndex(S.queue.length - 1, true); }
      break;
    case 'remove':
      removeAt(Number(c.i));
      break;
    case 'nudge':
      S.nudge = true;
      toast('A guest asked you to start the music');
      try { if (navigator.vibrate) navigator.vibrate([120, 80, 120]); } catch (e) {}
      updateStatus();
      setTimeout(() => { S.nudge = false; updateStatus(); }, 12000);
      break;
    case 'hello':
      if (c.from) S.guests.set(c.from, { name: c.name || 'Guest', role: 'guest', at: Date.now() });
      updateStatus(); publishState();
      break;
  }
}

function addTrack(t, next) {
  const track = { id: t.id, title: t.title || 'Untitled', artist: t.artist || '', dur: Number(t.dur) || 0 };
  if (next && S.qi >= 0) S.queue.splice(S.qi + 1, 0, track);
  else S.queue.push(track);
  if (S.queue.length > 100) S.queue = S.queue.slice(-100);
  saveQueue(); updateQueue();
  if (S.role === 'host') publishState();
}
function removeAt(i) {
  if (!(i >= 0 && i < S.queue.length)) return;
  const wasCurrent = i === S.qi;
  S.queue.splice(i, 1);
  if (i < S.qi) S.qi--;
  if (wasCurrent) {
    if (S.queue.length === 0) { S.qi = -1; S.playing = false; if (S.yt && S.ytReady) S.yt.stopVideo(); }
    else hostSetIndex(Math.min(S.qi, S.queue.length - 1), true);
  }
  saveQueue(); updateQueue(); updateNowPlaying(); updateControls();
  if (S.role === 'host') publishState();
}

/* ---------------- guest side ---------------- */
function send(type, extra) {
  if (S.role === 'host') return;
  const c = Object.assign({ id: rid(10), from: me.id, name: me.name || 'Guest', type: type, ts: Date.now() }, extra || {});
  pub(T('cmd'), c, false);
}
function guestPos() {
  const st = S.state; if (!st) return 0;
  if (!st.playing) return Number(st.pos) || 0;
  return (Number(st.pos) || 0) + (performance.now() - S.anchorAt) / 1000;
}
function posNow() { return S.role === 'host' ? hostPos() : guestPos(); }
function ytDuration() {
  try { if (S.yt && S.ytReady && S.yt.getDuration) { const d = S.yt.getDuration(); if (d > 0) return d; } } catch (e) {}
  return 0;
}
function durNow() {
  if (S.role === 'host') { const d = ytDuration(); if (d) return d; const t = current(); return (t && t.dur) || 0; }
  const st = S.state; return (st && st.track && st.track.dur) || 0;
}
function playingNow() { return S.role === 'host' ? S.playing : !!(S.state && S.state.playing); }
function queueNow() { return S.role === 'host' ? S.queue : ((S.state && S.state.queue) || []); }
function trackNow() { return S.role === 'host' ? current() : (S.state && S.state.track); }

/* ---------------- views ---------------- */
function renderHome() {
  if (client) { try { client.end(true); } catch (e) {} client = null; }
  document.title = 'Aux';
  app.innerHTML = `
  <div class="home">
    <div class="brand">Au<span>x</span></div>
    <p class="tag">One speaker, everyone's queue. The music plays on the host device. Everyone else joins with a code and runs the room.</p>
    <div class="card">
      <button class="btn primary" data-act="start">Start a room</button>
      <div class="share">
        <input class="field" id="yourname" placeholder="Your name (optional)" value="${esc(me.name)}" maxlength="18">
      </div>
    </div>
    <div class="card">
      <div class="row">
        <input class="field mono" id="codein" placeholder="Room code" maxlength="6" autocapitalize="characters" autocomplete="off" spellcheck="false">
        <button class="btn" data-act="join" style="max-width:110px">Join</button>
      </div>
      <p class="note">Guests get the controls, not the sound. Keep the host tab open, that is where the music comes out.</p>
    </div>
  </div>`;
}
function myName() {
  const inp = document.getElementById('yourname');
  if (inp && inp.value.trim()) { me.name = inp.value.trim().slice(0, 18); store.set('aux_name', me.name); }
  return me.name;
}

function enterRoom() {
  S.tab = 'queue'; S.results = null; S.query = ''; S.guests = new Map(); S.state = null; S.lastStateAt = 0;
  S.playing = false; S.qi = -1; S.queue = []; S.playerBlocked = false;
  if (S.role === 'host') { loadQueue(); if (!S.hostName) S.hostName = me.name || 'Host'; }
  renderRoom();
  onConnectHook = () => {
    sub(T('cmd')); sub(T('presence'));
    if (S.role === 'host') { ensurePlayer(); publishState(); }
    else {
      sub(T('state'));
      announce();
      setTimeout(() => { if (!S.state) updateStatus(); }, 1500);
    }
  };
  connectTransport();
  clearInterval(enterRoom._hb); clearInterval(enterRoom._pr); clearInterval(enterRoom._pg);
  if (S.role === 'host') {
    enterRoom._hb = setInterval(hostHeartbeat, 1000);
    setTimeout(updateControls, 600);
  } else {
    enterRoom._hb = setInterval(() => {
      announce();
      updateStatus();
    }, 12000);
  }
  enterRoom._pr = setInterval(updateProgress, 250);
}
function hostHeartbeat() {
  if (S.role !== 'host' || !client || !S.connected) return;
  S.tick++;
  const every = S.playing ? 4 : 12;
  if (S.tick % every === 0) publishState();
  for (const [id, g] of S.guests) if (Date.now() - g.at > 90000) S.guests.delete(id);
}
function announce() {
  if (!client || !S.connected) return;
  pub(T('presence'), { id: me.id, name: me.name || 'Guest', role: S.role, ts: Date.now() }, false);
  if (S.role === 'guest' && !S.state) send('hello');
}

function renderRoom() {
  const host = S.role === 'host';
  document.title = 'Aux · ' + S.code;
  app.innerHTML = `
  <div class="top">
    <div class="pill"><span class="dot" id="conn"></span><span id="roleTxt">${host ? 'Hosting' : 'Joined'}</span> · <b class="mono">${esc(S.code)}</b></div>
    <button class="pill" data-act="share">${ICON.copy}<span>${host ? 'Invite' : 'Link'}</span></button>
  </div>
  <div class="banner" id="statusBar">Connecting…</div>
  <button class="btn primary startbig" id="startBig" data-act="startbig" style="display:none">Start the music on this device</button>
  <div class="np">
    <div class="stage" id="stage">
      ${host ? '<div id="ytplayer"></div>' : '<img class="art" id="art" alt="">'}
      ${host ? '' : '<div class="veil"></div>'}
    </div>
    ${host ? '<div class="hint" id="tapLine" style="display:none;margin:-6px 0 12px">Tap the video above once. That tap is what lets the sound through on iPhone and iPad.</div>' : ''}
    <div class="t" id="npTitle">Nothing playing</div>
    <div class="a" id="npArtist">${host ? 'Search below or paste a YouTube link' : 'Waiting for the host'}</div>
    <input class="seek" id="seek" type="range" min="0" max="1000" value="0" step="1">
    <div class="times"><span id="tPos">0:00</span><span id="tDur">0:00</span></div>
    <div class="ctrls">
      <button class="ic" data-act="prev" aria-label="Previous">${ICON.prev}</button>
      <button class="ic big" id="pp" data-act="toggle" aria-label="Play or pause">${ICON.play}</button>
      <button class="ic" data-act="next" aria-label="Next">${ICON.next}</button>
    </div>
    <div class="vol">${ICON.vol}<input id="vol" type="range" min="0" max="100" value="${S.vol}" step="1"><span id="volTxt" style="width:34px;text-align:right">${S.vol}</span></div>
  </div>
  <div class="tabs">
    <button data-act="tab" data-tab="queue" class="${S.tab === 'queue' ? 'on' : ''}">Queue</button>
    <button data-act="tab" data-tab="search" class="${S.tab === 'search' ? 'on' : ''}">Add music</button>
  </div>
  <div id="panel"></div>`;
  renderPanel();
  updateNowPlaying(); updateQueue(); updateControls(); updateStatus();
}
function switchTab(tab) {
  S.tab = tab;
  const btns = document.querySelectorAll('[data-act="tab"]');
  for (let k = 0; k < btns.length; k++) btns[k].classList.toggle('on', btns[k].getAttribute('data-tab') === tab);
  renderPanel();
}
function renderPanel() {
  const panel = document.getElementById('panel');
  if (!panel) return;
  if (S.tab === 'queue') { updateQueue(); return; }
  panel.innerHTML = `
    <div class="searchbar">
      <input class="field" id="q" placeholder="Search songs" value="${esc(S.query)}" autocomplete="off" autocapitalize="none" spellcheck="false">
      <button class="btn" data-act="search">Go</button>
    </div>
    <div class="searchbar">
      <input class="field" id="linkin" placeholder="Paste a YouTube link" autocomplete="off" autocapitalize="none" spellcheck="false">
      <button class="btn" data-act="addlink">Add</button>
    </div>
    <div class="list" id="results"><div class="empty">Search a song, or paste a link. Anyone in the room can add.</div></div>`;
  renderResults();
}

function updateNowPlaying() {
  const t = trackNow();
  const art = document.getElementById('art');
  const title = document.getElementById('npTitle');
  const artist = document.getElementById('npArtist');
  if (!title) return;
  if (!t) {
    title.textContent = 'Nothing playing';
    artist.textContent = S.role === 'host' ? 'Search below or paste a YouTube link' : 'Waiting for the host';
    if (art) { art.removeAttribute('src'); art.style.display = 'none'; }
  } else {
    title.textContent = t.title || 'Untitled';
    artist.textContent = t.artist || '';
    if (art) { art.style.display = ''; art.src = 'https://i.ytimg.com/vi/' + t.id + '/hqdefault.jpg'; }
  }
  const d = durNow();
  const td = document.getElementById('tDur'); if (td) td.textContent = fmt(d);
}
function updateProgress() {
  const p = document.getElementById('seek'); if (!p || S.dragging) return;
  const d = durNow(), pos = posNow();
  p.value = d > 0 ? String(Math.min(1000, Math.round(pos / d * 1000))) : '0';
  const tp = document.getElementById('tPos'); if (tp) tp.textContent = fmt(pos);
  const td = document.getElementById('tDur'); if (td && d > 0) td.textContent = fmt(d);
}
function updateControls() {
  const tl = document.getElementById('tapLine');
  if (tl) tl.style.display = (S.role === 'host' && queueNow().length > 0 && !playingNow()) ? '' : 'none';
  const sb = document.getElementById('startBig');
  if (sb) sb.style.display = (S.role === 'host' && queueNow().length > 0 && !playingNow()) ? '' : 'none';
  const pp = document.getElementById('pp');
  if (pp) pp.innerHTML = playingNow() ? ICON.pause : ICON.play;
  const q = queueNow();
  const prev = document.querySelector('[data-act="prev"]');
  const next = document.querySelector('[data-act="next"]');
  if (prev) prev.disabled = q.length === 0;
  if (next) next.disabled = q.length === 0;
}
function updateVol() {
  const v = S.role === 'host' ? S.vol : ((S.state && Number(S.state.vol)) || 0);
  const inp = document.getElementById('vol'); const txt = document.getElementById('volTxt');
  if (inp && document.activeElement !== inp) inp.value = String(v);
  if (txt) txt.textContent = String(v);
}
function updateStatus() {
  const bar = document.getElementById('statusBar'); if (!bar) return;
  const dot = document.getElementById('conn'); if (dot) { dot.className = 'dot ' + (S.connected ? 'on' : 'off'); }
  const st = S.state;
  if (!S.connected) { bar.innerHTML = '<b>Reconnecting…</b>'; return; }
  if (S.role === 'host') {
    const n = Array.from(S.guests.values()).filter(g => Date.now() - g.at < 60000).length;
    const idle = queueNow().length > 0 && !playingNow();
    bar.className = 'banner' + (idle || S.nudge ? ' alert' : '');
    if (idle) {
      bar.innerHTML = '<b>Sound is off.</b> Tap “Start the music on this device” — the browser needs that tap once.' +
        (S.nudge ? ' A guest asked for sound.' : '');
      return;
    }
    bar.innerHTML = '<b>You are the speaker.</b> ' + (n ? n + (n === 1 ? ' device' : ' devices') + ' in the room' : 'Nobody has joined yet, send the code');
    return;
  }
  if (!st) { bar.innerHTML = '<b>Connecting to the host…</b>'; return; }
  const stale = Date.now() - S.lastStateAt > 40000;
  if (stale) { bar.innerHTML = '<b>Host is offline.</b> Controls resume when they come back'; return; }
  const n = (st.guests || []).length + 1;
  if (!st.playing) {
    bar.className = 'banner alert';
    bar.innerHTML = '<b>Sound is off on the host device.</b> <button class="mini" data-act="nudge">Nudge host</button>';
    return;
  }
  bar.className = 'banner';
  bar.innerHTML = '<b>' + esc(st.hostName || 'Host') + "'s speaker.</b> " + n + (n === 1 ? ' device' : ' devices') + ' connected';
}
function updateQueue() {
  const panel = document.getElementById('panel');
  if (!panel || S.tab !== 'queue') return;
  const q = queueNow();
  const cur = S.role === 'host' ? S.qi : (S.state ? S.state.qi : -1);
  if (!q.length) {
    panel.innerHTML = '<div class="empty">The queue is empty.<br>Open Add music to put something on.</div>';
    return;
  }
  panel.innerHTML = '<div class="list">' + q.map((t, i) => `
    <div class="item ${i === cur ? 'now' : ''}">
      <span class="num">${i === cur ? '▶' : (i + 1)}</span>
      <img src="https://i.ytimg.com/vi/${esc(t.id)}/default.jpg" alt="" loading="lazy">
      <div class="m"><b>${esc(t.title)}</b><small>${esc(t.artist || '')}${t.dur ? ' · ' + fmt(t.dur) : ''}</small></div>
      <div class="acts">
        <button data-act="jump" data-i="${i}" aria-label="Play this">${ICON.play}</button>
        <button data-act="remove" data-i="${i}" aria-label="Remove">${ICON.x}</button>
      </div>
    </div>`).join('') + '</div>';
}

/* ---------------- search ---------------- */
const KNOWN_INSTANCES = [
  'yt.chocolatemoo53.com', 'inv.nadeko.net', 'invidious.nerdvpn.de',
  'invidious.tiekoetter.com', 'yewtu.be', 'invidious.f5.si', 'iv.melmac.space'
];
let dynInstances = [];
(async function warmInstances() {
  try {
    const r = await fetch('https://api.invidious.io/instances.json?sort_by=health', { cache: 'no-store' });
    const j = await r.json();
    dynInstances = j.filter(x => x[1] && x[1].api && String(x[0]).indexOf('.onion') === -1)
      .map(x => x[0]).slice(0, 8);
  } catch (e) {}
})();

async function searchSongs(q) {
  const good = store.get('aux_inst', '');
  const list = [];
  const push = h => { if (h && list.indexOf(h) === -1) list.push(h); };
  push(good); dynInstances.forEach(push); KNOWN_INSTANCES.forEach(push);
  for (const host of list) {
    try {
      const ctl = new AbortController();
      const to = setTimeout(() => ctl.abort(), 9000);
      const r = await fetch('https://' + host + '/api/v1/search?q=' + encodeURIComponent(q) + '&type=video', { signal: ctl.signal });
      clearTimeout(to);
      if (!r.ok) continue;
      const j = await r.json();
      if (!Array.isArray(j) || !j.length) continue;
      store.set('aux_inst', host);
      return j.filter(v => v && v.videoId).slice(0, 20).map(v => ({
        id: v.videoId,
        title: v.title || 'Untitled',
        artist: v.author || '',
        dur: Number(v.lengthSeconds) || 0
      }));
    } catch (e) {}
  }
  throw new Error('no instance');
}
function parseVideoId(text) {
  const s = String(text || '').trim();
  const m = s.match(/(?:v=|youtu\.be\/|\/shorts\/|\/embed\/|\/live\/)([A-Za-z0-9_-]{11})/);
  if (m) return m[1];
  if (/^[A-Za-z0-9_-]{11}$/.test(s)) return s;
  return null;
}
async function metaFor(id) {
  try {
    const r = await fetch('https://www.youtube.com/oembed?url=' + encodeURIComponent('https://www.youtube.com/watch?v=' + id) + '&format=json');
    if (r.ok) {
      const j = await r.json();
      return { id: id, title: j.title || 'YouTube video', artist: j.author_name || '', dur: 0 };
    }
  } catch (e) {}
  return { id: id, title: 'YouTube video', artist: '', dur: 0 };
}

function renderResults() {
  const box = document.getElementById('results'); if (!box) return;
  if (S.searching) { box.innerHTML = '<div class="empty"><span class="spin"></span> Searching</div>'; return; }
  if (!S.results) { box.innerHTML = '<div class="empty">Search a song, or paste a link. Anyone in the room can add.</div>'; return; }
  if (!S.results.length) { box.innerHTML = '<div class="empty">No results. Try different words, or paste a link.</div>'; return; }
  box.innerHTML = S.results.map((t, i) => `
    <div class="item">
      <img src="https://i.ytimg.com/vi/${esc(t.id)}/default.jpg" alt="" loading="lazy">
      <div class="m"><b>${esc(t.title)}</b><small>${esc(t.artist)}${t.dur ? ' · ' + fmt(t.dur) : ''}</small></div>
      <div class="acts">
        <button data-act="playnow" data-i="${i}" aria-label="Play now">${ICON.play}</button>
        <button data-act="enqueue" data-i="${i}" aria-label="Add to queue">${ICON.add}</button>
      </div>
    </div>`).join('');
}

/* ---------------- actions ---------------- */
function doSearch() {
  const q = (document.getElementById('q') || {}).value || '';
  S.query = q.trim();
  if (!S.query) return;
  S.searching = true; S.results = null; renderResults();
  searchSongs(S.query).then(r => {
    S.searching = false; S.results = r; renderResults();
  }).catch(() => {
    S.searching = false; S.results = [];
    renderResults();
    toast('Search is down right now. Paste a YouTube link instead');
  });
}
async function addLink() {
  const inp = document.getElementById('linkin');
  const id = parseVideoId(inp ? inp.value : '');
  if (!id) { toast('That does not look like a YouTube link'); return; }
  const t = await metaFor(id);
  addFromUI(t, true);
  if (inp) inp.value = '';
  toast('Added: ' + t.title.slice(0, 40));
}
function addFromUI(track, playNow) {
  if (S.role === 'host') {
    addTrack(track, false);
    if (playNow || !current()) hostSetIndex(S.queue.length - 1, true);
  } else {
    send(playNow ? 'playNow' : 'add', { track: track });
    toast(playNow ? 'Sent to the host' : 'Added to the queue');
  }
}

app.addEventListener('click', ev => {
  const btn = ev.target.closest('[data-act]');
  if (!btn) return;
  const act = btn.getAttribute('data-act');
  const i = Number(btn.getAttribute('data-i'));
  if (act === 'start') { myName(); startRoom(); }
  else if (act === 'join') { myName(); joinRoom((document.getElementById('codein') || {}).value); }
  else if (act === 'share') { shareRoom(); }
  else if (act === 'tab') { switchTab(btn.getAttribute('data-tab')); }
  else if (act === 'search') { doSearch(); }
  else if (act === 'addlink') { addLink(); }
  else if (act === 'startbig') {
    if (S.role === 'host') { if (current()) hostPlay(); else switchTab('search'); }
    else { send('play'); toast('Asked the host to play'); }
  }
  else if (act === 'nudge') { send('nudge'); toast('Nudged the host'); }
  else if (act === 'toggle') {
    if (S.role === 'host') { S.playing ? hostPause() : hostPlay(); }
    else { send('toggle'); if (!playingNow()) toast('Asked the host to play'); }
  }
  else if (act === 'next') { S.role === 'host' ? hostNext() : send('next'); }
  else if (act === 'prev') { S.role === 'host' ? hostPrev() : send('prev'); }
  else if (act === 'jump') { S.role === 'host' ? hostSetIndex(i, true) : send('jump', { i: i }); }
  else if (act === 'remove') { S.role === 'host' ? removeAt(i) : send('remove', { i: i }); }
  else if (act === 'playnow') { const t = S.results && S.results[i]; if (t) addFromUI(t, true); }
  else if (act === 'enqueue') { const t = S.results && S.results[i]; if (t) addFromUI(t, false); }
});
app.addEventListener('click', ev => {
  const stage = ev.target.closest('#stage');
  if (stage && S.role === 'host' && current() && !playingNow()) hostPlay();
});
app.addEventListener('input', ev => {
  const el = ev.target;
  if (el.id === 'seek') {
    S.dragging = true;
    const d = durNow();
    const tp = document.getElementById('tPos');
    if (tp && d) tp.textContent = fmt(d * (Number(el.value) / 1000));
  }
  if (el.id === 'vol') {
    const v = Number(el.value);
    const txt = document.getElementById('volTxt'); if (txt) txt.textContent = String(v);
    if (S.role === 'host') hostVolume(v);
  }
});
app.addEventListener('change', ev => {
  const el = ev.target;
  if (el.id === 'seek') {
    S.dragging = false;
    const d = durNow();
    const sec = d * (Number(el.value) / 1000);
    if (S.role === 'host') hostSeek(sec); else send('seek', { sec: sec });
  }
  if (el.id === 'vol' && S.role === 'guest') send('vol', { v: Number(el.value) });
  if (el.id === 'yourname') myName();
});
app.addEventListener('keydown', ev => {
  if (ev.key !== 'Enter') return;
  if (ev.target.id === 'codein') { myName(); joinRoom(ev.target.value); }
  if (ev.target.id === 'q') doSearch();
  if (ev.target.id === 'linkin') addLink();
});
function shareRoom() {
  const link = roomLink();
  const text = S.code + '  ' + link;
  if (navigator.share) { navigator.share({ title: 'Aux room ' + S.code, text: text, url: link }).catch(() => {}); return; }
  copy(link);
}
function copy(txt) {
  const done = () => toast('Link copied: ' + txt, 3000);
  if (navigator.clipboard && navigator.clipboard.writeText) {
    navigator.clipboard.writeText(txt).then(done).catch(() => fallback());
  } else fallback();
  function fallback() {
    const ta = document.createElement('textarea');
    ta.value = txt; ta.style.position = 'fixed'; ta.style.opacity = '0';
    document.body.appendChild(ta); ta.select();
    try { document.execCommand('copy'); done(); } catch (e) { toast(txt, 5000); }
    ta.remove();
  }
}
document.addEventListener('visibilitychange', () => {
  if (!document.hidden && S.role === 'host' && S.connected) publishState();
});

/* ---------------- read-only diagnostics ---------------- */
window.auxState = () => ({
  role: S.role, code: S.code, connected: S.connected, playing: playingNow(),
  blocked: S.playerBlocked, qi: S.qi, queue: queueNow().map(t => t.title),
  track: (trackNow() || {}).title || null,
  ytState: (S.yt && S.yt.getPlayerState) ? S.yt.getPlayerState() : null,
  pos: Math.round(posNow()), dur: Math.round(durNow()),
  guests: Array.from(S.guests.keys()).length
});

/* ---------------- go ---------------- */
route();
})();

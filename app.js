import { parseTarget } from './target.js';
import { LANGS, T } from './i18n.js';

// All brokers at once, deduped by id: failover would split nodes into groups that can't see each other.
// ponytail: free public brokers, no auth, results can be forged. Run your own broker if that matters.
const BROKERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt', 'wss://test.mosquitto.org:8081/mqtt'];
const BASE = 'tabping-7c41e9/v3', ALL = BASE + '/all';
const TTL = 180000, JOBS_PER_MIN = 10, COOLDOWN = 10000, MAX_ACTIVE = 3, MAX_NODES_PER_JOB = 100, WAIT = 30000;

const STATUS = ['wait', 'up', 'failed', 'timeout', 'busy', 'lost'];

const $ = id => document.getElementById(id);
const me = crypto.randomUUID().slice(0, 13);
const picked = new Set(); // countries to test from, empty = all
const nodes = new Map(), seen = new Set(), cooldown = new Map(), running = new Map();
let country = '', city = '', err = '', enabled = localStorage.getItem('node') !== 'off', recent = [], lastHere = 0, done = 0, job = null;

let lang = [localStorage.getItem('lang'), ...navigator.languages.map(l => l.slice(0, 2))].find(l => Object.hasOwn(LANGS, l)) || 'en';
let t = T[lang], regions;
const flag = c => String.fromCodePoint(...[...c].map(x => 0x1F1A5 + x.charCodeAt(0)));
const land = c => { try { return c ? `${flag(c)} ${regions.of(c)}` : t.unknown; } catch { return t.unknown; } };
const place = (c, y) => land(c) + (y ? t.sep + y : '');
const okId = s => typeof s === 'string' && /^[\w-]{1,40}$/.test(s);
const okCountry = s => typeof s === 'string' && /^[A-Z]{2}$/.test(s) ? s : '';
const okCity = s => typeof s === 'string' && /^[\p{L}\p{M} .,'’()-]{1,40}$/u.test(s) ? s : '';
const okMs = n => Number.isFinite(n) && n >= 0 && n < 60000 ? Math.round(n) : null;

// ---------- transport
const clients = BROKERS.map(url => {
  const c = mqtt.connect(url, { clientId: 'hp-' + crypto.randomUUID().slice(0, 18), keepalive: 120, reconnectPeriod: 5000, queueQoSZero: false });
  c.on('connect', () => {
    c.subscribe(job ? [ALL, `${BASE}/r/${job.id}`] : ALL, () => { send(ALL, { t: 'hello' }); here(true); });
    render();
  });
  c.on('close', render);
  c.on('error', () => {});
  c.on('message', (topic, buf, packet) => {
    if (packet.retain || buf.length > 600) return;
    let m; try { m = JSON.parse(buf.toString()); } catch { return; }
    if (!m || typeof m !== 'object') return;
    topic === ALL ? onAll(m) : onResult(topic, m);
  });
  return c;
});
const send = (topic, m) => clients.forEach(c => c.connected && c.publish(topic, JSON.stringify(m)));

function here(force) {
  if (!enabled || (!force && Date.now() - lastHere < 5000)) return;
  lastHere = Date.now();
  nodes.set(me, { c: country, y: city, at: lastHere });
  send(ALL, { t: 'here', n: me, c: country, y: city });
  render();
}

function onAll(m) {
  if (m.t === 'hello') here();
  else if (m.t === 'here' && okId(m.n) && (nodes.has(m.n) || nodes.size < 5000)) { nodes.set(m.n, { c: okCountry(m.c), y: okCity(m.y), at: Date.now() }); render(); }
  else if (m.t === 'bye' && okId(m.n) && m.n !== me) { nodes.delete(m.n); render(); }
  else if (m.t === 'job') onJob(m);
}

// ---------- being a node
const worker = new Worker('probe.js');
worker.onmessage = ({ data }) => {
  if (data.tick) {
    const now = Date.now();
    for (const [id, n] of nodes) if (now - n.at > TTL) nodes.delete(id);
    return enabled ? here(true) : render();
  }
  const r = running.get(data.id);
  if (!r) return;
  running.delete(data.id);
  done++;
  reply(data.id, data.status, { ms: data.ms, min: data.min, lost: data.lost });
  render();
};
const reply = (id, s, extra) => send(`${BASE}/r/${id}`, { n: me, c: country, y: city, s, ...extra });

function onJob(m) {
  // Give to get: only jobs from a node we currently see online.
  // ponytail: stops casual freeloaders; a custom client can still fake presence, that needs a real server.
  if (!enabled || !okId(m.id) || !nodes.has(m.n) || seen.has(m.id) || !['ping', 'http'].includes(m.type)) return;
  seen.add(m.id);
  if (seen.size > 500) seen.delete(seen.values().next().value);
  let target; try { target = parseTarget(m.target); } catch { return; }
  const only = Array.isArray(m.cc) ? m.cc.slice(0, 50).filter(okCountry) : [];
  if (m.cc !== undefined && !only.includes(country)) return;
  const pool = only.length ? [...nodes.values()].filter(n => only.includes(n.c)).length : nodes.size;
  // Bounds the load one click can put on a target, however many nodes are online.
  if (Math.random() > MAX_NODES_PER_JOB / pool) return;

  const now = Date.now(), host = new URL(target).hostname;
  recent = recent.filter(t => now - t < 60000);
  for (const [h, t] of cooldown) if (now - t > COOLDOWN) cooldown.delete(h);
  if (recent.length >= JOBS_PER_MIN || running.size >= MAX_ACTIVE || cooldown.has(host)) return reply(m.id, 'busy');
  recent.push(now); cooldown.set(host, now); running.set(m.id, target);
  reply(m.id, 'wait');
  worker.postMessage({ id: m.id, type: m.type, target });
  log(target);
}

// ---------- asking
function ask(type, target) {
  if (job) { clearTimeout(job.timer); clients.forEach(c => c.unsubscribe(`${BASE}/r/${job.id}`)); }
  const mine = job = { id: crypto.randomUUID(), type, target, rows: new Map() };
  const m = { t: 'job', n: me, id: mine.id, type: type === 'icmp' ? 'ping' : type, target, cc: picked.size ? [...picked].slice(0, 50) : undefined };
  // Publish on each broker only once its own result subscription is live; presence first, so every node knows us.
  clients.forEach(c => c.connected && c.subscribe(`${BASE}/r/${mine.id}`, () => {
    c.publish(ALL, JSON.stringify({ t: 'here', n: me, c: country, y: city }));
    c.publish(ALL, JSON.stringify(m));
  }));
  mine.timer = setTimeout(() => {
    for (const r of mine.rows.values()) if (r.s === 'wait') r.s = 'lost';
    mine.over = true;
    renderJob();
  }, WAIT);
  if (type === 'icmp') realPing(mine);
  renderJob();
}

// Real ICMP ping, which a browser cannot do: Globalping's own probes run it, in the same countries.
// Free and keyless, 250 probe-tests an hour per visitor IP, hence at most 15 probes a run.
const GP = 'https://api.globalping.io/v1/measurements';
async function realPing(mine) {
  const online = [...new Set([...nodes.values()].map(n => n.c).filter(Boolean))];
  const where = (picked.size ? [...picked] : online).slice(0, 5);
  const call = async (url, opt) => {
    const r = await fetch(url, { signal: AbortSignal.timeout(10000), referrerPolicy: 'no-referrer', ...opt });
    if (!r.ok) throw Error(r.status);
    return r.json();
  };
  try {
    const { id } = await call(GP, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({
      type: 'ping', target: new URL(mine.target).hostname.replace(/^\[|\]$/g, ''), measurementOptions: { packets: 3 },
      ...(where.length ? { locations: where.map(c => ({ country: c, limit: 3 })) } : { limit: 5 }) }) });
    for (let i = 0, m; i < 20 && job === mine && m?.status !== 'finished'; i++) {
      await new Promise(r => setTimeout(r, 1000));
      m = await call(`${GP}/${encodeURIComponent(id)}`);
      m.results.forEach(({ probe: p, result: r }, n) => {
        const st = r.stats ?? {}, s = r.status === 'in-progress' ? 'wait' : st.rcv > 0 ? 'up' : r.status === 'finished' ? 'noping' : 'gpfail';
        mine.rows.set('gp:' + n, { s, c: okCountry(p.country), y: okCity(p.city), ms: okMs(st.avg), min: okMs(st.min), lost: okMs(st.total - st.rcv), net: String(p.network).slice(0, 40) });
      });
      if (job === mine) renderJob();
    }
  } catch (e) {
    mine.gpErr = e.message === '429' ? 'e_gpLimit' : e.message === '422' ? 'e_gpNone' : 'e_gp';
    if (job === mine) renderJob();
  }
}

function onResult(topic, m) {
  if (!job || job.over || topic !== `${BASE}/r/${job.id}` || !okId(m.n) || !STATUS.includes(m.s)) return;
  const old = job.rows.get(m.n);
  if ((old && old.s !== 'wait') || (!old && job.rows.size >= 500)) return;
  job.rows.set(m.n, { s: m.s, c: okCountry(m.c), y: okCity(m.y), ms: okMs(m.ms), min: okMs(m.min), lost: okMs(m.lost) });
  renderJob();
}

// ---------- UI (peer data only ever goes through textContent)
const el = (tag, text, cls) => { const e = document.createElement(tag); e.textContent = text; if (cls) e.className = cls; return e; };

function render() {
  const up = clients?.filter(c => c.connected).length ?? 0;
  $('net').textContent = up ? t.connected : t.connecting;
  $('net').className = up ? 'up' : 'wait';
  $('count').textContent = nodes.size;
  $('go').disabled = !up || !enabled || $('go').dataset.cool === '1';
  $('toggle').textContent = enabled ? t.off : t.on;
  $('mine').textContent = enabled ? [t.nodeOn, place(country, city), t.done(done)].filter(Boolean).join(' · ') : t.nodeOff;
  $('err').textContent = err && t['e_' + err];
  renderCountries();
  const by = {};
  for (const n of nodes.values()) { const p = place(n.c, n.y); by[p] = (by[p] || 0) + 1; }
  $('places').replaceChildren(...Object.entries(by).sort((a, b) => b[1] - a[1]).map(([p, n]) => el('li', `\u2068${p}\u2069 (${n})`)));
}

let chipKey = '';
function renderCountries() {
  const by = new Map([...picked].map(c => [c, 0]));
  for (const n of nodes.values()) if (n.c) by.set(n.c, (by.get(n.c) || 0) + 1);
  const list = [...by].sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
  const key = lang + [...picked] + '|' + list;
  if (key === chipKey) return;
  chipKey = key;
  const focused = $('countries').contains(document.activeElement) ? document.activeElement.value : null;
  const chip = (value, text, checked) => {
    const label = document.createElement('label'), box = document.createElement('input');
    box.type = 'checkbox'; box.value = value; box.checked = checked;
    label.append(box, el('span', text));
    return label;
  };
  $('countries').replaceChildren(chip('', t.all, !picked.size), ...list.map(([c, n]) => chip(c, `${land(c)} (${n})`, picked.has(c))));
  if (focused !== null) [...$('countries').querySelectorAll('input')].find(b => b.value === focused)?.focus();
}
$('countries').onchange = ({ target: b }) => {
  if (!b.value) picked.clear(); else if (b.checked) picked.add(b.value); else picked.delete(b.value);
  chipKey = ''; renderCountries();
};

function renderJob() {
  const rows = [...job.rows], up = rows.filter(([, r]) => r.s === 'up');
  $('result').hidden = false;
  $('title').textContent = job.target.replace('https://', '');
  const waiting = !job.over && (!rows.length || rows.some(([, r]) => r.s === 'wait'));
  $('sum').textContent = !rows.length ? (job.over ? t.none : t.waiting) : t.sum(up.length, rows.length) + (waiting ? t.more : '');
  $('gpErr').textContent = job.gpErr ? t[job.gpErr] : '';
  $('rows').replaceChildren(...rows.sort((a, b) => (a[1].ms ?? 1e9) - (b[1].ms ?? 1e9)).map(([id, r]) => {
    const tr = document.createElement('tr');
    const ms = r.ms === null || r.s === 'timeout' ? '-' : `${r.ms} ms`;
    const extra = r.s === 'up' && r.min !== null ? `min ${r.min} ms${r.lost ? ` · lost ${r.lost}/3` : ''}` : '';
    const who = el('td', place(r.c, r.y) + (id === me ? ` (${t.you})` : ''));
    who.append(el('small', r.net ? `${r.net} · Globalping` : id.slice(0, 8), 'ltr'));
    const time = el('td', ms, 'ltr num');
    time.append(el('small', extra));
    if (job.type === 'icmp') time.append(el('small', r.net ? 'ICMP' : 'HTTPS'));
    tr.append(who, el('td', t['s_' + r.s], r.s), time);
    return tr;
  }));
}

function log(target) {
  $('log').prepend(el('li', target.replace('https://', ''), 'ltr'));
  while ($('log').children.length > 10) $('log').lastChild.remove();
}

$('form').onsubmit = e => {
  e.preventDefault();
  err = enabled ? '' : 'off';
  let target; if (enabled) try { target = parseTarget($('target').value); } catch (x) { err = x.message; }
  render();
  if (err) return;
  ask(new FormData(e.target).get('type'), target);
  $('go').dataset.cool = '1'; render();
  setTimeout(() => { $('go').dataset.cool = ''; render(); }, COOLDOWN);
};

$('toggle').onclick = () => {
  enabled = !enabled; err = '';
  localStorage.setItem('node', enabled ? 'on' : 'off');
  if (enabled) here(true); else { nodes.delete(me); send(ALL, { t: 'bye', n: me }); render(); }
};
addEventListener('pagehide', () => send(ALL, { t: 'bye', n: me }));
addEventListener('pageshow', e => e.persisted && here(true));

function setLang(l) {
  lang = l; t = T[l];
  regions = new Intl.DisplayNames(l, { type: 'region' });
  document.documentElement.lang = l;
  document.documentElement.dir = l === 'fa' ? 'rtl' : 'ltr';
  document.title = t.pageTitle;
  for (const e of document.querySelectorAll('[data-t]')) e.textContent = t[e.dataset.t];
  for (const e of document.querySelectorAll('[data-label]')) e.setAttribute('aria-label', t[e.dataset.label]);
  render(); if (job) renderJob();
}
$('lang').append(...Object.entries(LANGS).map(([v, name]) => new Option(name, v, false, v === lang)));
$('lang').onchange = e => { localStorage.setItem('lang', e.target.value); setLang(e.target.value); };
setLang(lang);
// GeoJS has no city for many Iranian networks, so ipwho.is fills in; Cloudflare gives the country if both are blocked.
const geo = (url, read) => fetch(url, { signal: AbortSignal.timeout(8000), referrerPolicy: 'no-referrer' })
  .then(r => r.ok ? read(r) : Promise.reject(Error(r.status)));
(async () => {
  for (const [url, read] of [
    ['https://get.geojs.io/v1/ip/geo.json', r => r.json()],
    ['https://ipwho.is/', r => r.json()],
    ['https://cloudflare.com/cdn-cgi/trace', async r => ({ country_code: (await r.text()).match(/^loc=(.*)$/m)?.[1] })],
  ]) {
    if (country && (city || url.includes('cloudflare'))) break;
    try {
      const g = await geo(url, read);
      country ||= okCountry(g.country_code);
      if (g.country_code === country) city = okCity(g.city);
      here(true);
    } catch {}
  }
})();

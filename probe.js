// Worker: background tabs throttle page timers to ~1/min, workers are not throttled that way.
// Request count and timeout are fixed here on purpose; a job message cannot change them.
const TIMEOUT = 6000, PINGS = 3;
setInterval(() => postMessage({ tick: true }), 45000);

async function hit(url, method) {
  const ac = new AbortController();
  let timedOut = false;
  const timer = setTimeout(() => { timedOut = true; ac.abort(); }, TIMEOUT);
  const t = performance.now();
  try {
    await fetch(url, { method, mode: 'no-cors', cache: 'no-store', credentials: 'omit', referrerPolicy: 'no-referrer', signal: ac.signal });
    return { status: 'up', ms: performance.now() - t };
  } catch {
    return { status: timedOut ? 'timeout' : 'failed', ms: performance.now() - t };
  } finally { clearTimeout(timer); ac.abort(); } // headers are enough, drop the body
}

// A page cannot use the system resolver, so each node asks public DNS-over-HTTPS servers itself.
// All at once, first real answer wins: some of them are blocked in some countries.
const DOH = { Cloudflare: 'https://cloudflare-dns.com/dns-query', Google: 'https://dns.google/resolve', AliDNS: 'https://dns.alidns.com/resolve' };
async function dns(host) {
  const t = performance.now(), signal = AbortSignal.timeout(TIMEOUT);
  const q = async (base, type) => {
    const r = await fetch(`${base}?name=${encodeURIComponent(host)}&type=${type}`,
      { headers: { Accept: 'application/dns-json' }, cache: 'no-store', credentials: 'omit', referrerPolicy: 'no-referrer', signal });
    const j = await r.json();
    if (j.Status !== 0 && j.Status !== 3) throw Error('dns ' + j.Status);
    const code = type === 'A' ? 1 : 28;
    return { nx: j.Status === 3, ips: (j.Answer ?? []).filter(a => a.type === code).map(a => a.data) };
  };
  try {
    return await Promise.any(Object.entries(DOH).map(async ([via, base]) => {
      const [a, b] = await Promise.all([q(base, 'A'), q(base, 'AAAA')]);
      const ips = [...a.ips.slice(0, 4), ...b.ips.slice(0, 3)];
      return { status: ips.length ? 'up' : a.nx ? 'nx' : 'noip', ms: performance.now() - t, ips, via };
    }));
  } catch { return { status: 'nodns' }; }
}

onmessage = async ({ data: { id, type, target } }) => {
  if (type === 'dns') return postMessage({ id, ...await dns(new URL(target).hostname) });
  let r = await hit(target, type === 'http' ? 'GET' : 'HEAD');
  if (type === 'ping' && r.status === 'up') { // first hit only warmed up DNS + TLS
    const all = [];
    for (let i = 0; i < PINGS; i++) all.push(await hit(target, 'HEAD'));
    const ms = all.filter(x => x.status === 'up').map(x => x.ms).sort((a, b) => a - b);
    r = ms.length ? { status: 'up', ms: ms[ms.length >> 1], min: ms[0], lost: PINGS - ms.length } : all[0];
  }
  const host = new URL(target).hostname;
  if (r.status !== 'up' && !/^(\[.*|[\d.]+)$/.test(host)) { // the browser hides the reason, DNS narrows it down
    const d = (await dns(host)).status;
    if (d === 'nx' || d === 'noip') r.status = d;
    else if (d === 'up' && r.status === 'failed') r.status = 'nohttps';
  }
  postMessage({ id, ...r });
};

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

onmessage = async ({ data: { id, type, target } }) => {
  let r = await hit(target, type === 'http' ? 'GET' : 'HEAD');
  if (type === 'ping' && r.status === 'up') { // first hit only warmed up DNS + TLS
    const all = [];
    for (let i = 0; i < PINGS; i++) all.push(await hit(target, 'HEAD'));
    const ms = all.filter(x => x.status === 'up').map(x => x.ms).sort((a, b) => a - b);
    r = ms.length ? { status: 'up', ms: ms[ms.length >> 1], min: ms[0], lost: PINGS - ms.length } : all[0];
  }
  postMessage({ id, ...r });
};

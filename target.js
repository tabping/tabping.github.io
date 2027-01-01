// Runs on the RECEIVING node too: the topic is public, so the sender's UI proves nothing.
// Returns a bare https origin, or throws an Error whose message is a key of app.js ERRORS.
export function parseTarget(input) {
  const s = String(input).trim();
  if (!s || s.length > 255) throw Error('invalid');
  if (/^http:\/\//i.test(s)) throw Error('http'); // mixed content: blocked on an https page
  let u;
  try {
    const bareV6 = /^[0-9a-f]*:[0-9a-f:.]*:[0-9a-f:.]*$/i.test(s);
    u = new URL(/^https:\/\//i.test(s) ? s : 'https://' + (bareV6 ? `[${s}]` : s));
  } catch { throw Error('invalid'); }
  if (u.protocol !== 'https:' || u.username || u.password) throw Error('invalid');
  if (!['', '8443'].includes(u.port)) throw Error('port');

  const h = u.hostname.replace(/\.$/, '');
  if (h.startsWith('[')) { if (!publicV6(h.slice(1, -1))) throw Error('private'); }
  else if (/^\d+\.\d+\.\d+\.\d+$/.test(h)) { if (!publicV4(h.split('.').map(Number))) throw Error('private'); }
  else if (!h.includes('.') || /\.(localhost|local|internal|intranet|lan|home|corp|arpa)$/.test(h)) throw Error('private');
  return u.origin; // path and query dropped; a target can still redirect elsewhere (no-cors cannot refuse redirects)
}

function publicV4([a, b, c]) {
  return !(a === 0 || a === 10 || a === 127 || a >= 224 ||
    (a === 100 && b >= 64 && b < 128) || (a === 169 && b === 254) ||
    (a === 172 && b >= 16 && b < 32) || (a === 192 && b === 168) ||
    (a === 192 && b === 0 && (c === 0 || c === 2)) || (a === 198 && (b === 18 || b === 19)) ||
    (a === 198 && b === 51 && c === 100) || (a === 203 && b === 0 && c === 113));
}

function publicV6(h) {
  const [a, b = '0'] = h.split(':');
  const x = parseInt(a || '0', 16), y = parseInt(b || '0', 16);
  // Only global unicast 2000::/3, minus Teredo, documentation and 6to4 (which can embed private v4).
  return x >= 0x2000 && x <= 0x3fff && x !== 0x2002 && !(x === 0x2001 && (y === 0 || y === 0xdb8));
}

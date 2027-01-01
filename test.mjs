// node test.mjs
import assert from 'node:assert';
import { parseTarget as p } from './target.js';
const ok = { 'example.com': 'https://example.com', ' https://Example.com/a?b=1 ': 'https://example.com',
  '1.1.1.1': 'https://1.1.1.1', 'example.com:8443': 'https://example.com:8443',
  '2606:4700:4700::1111': 'https://[2606:4700:4700::1111]', '172.32.0.1': 'https://172.32.0.1' };
for (const [i, o] of Object.entries(ok)) assert.equal(p(i), o, i);
const bad = { private: ['127.0.0.1', '127.1', '0x7f000001', '2130706433', '0177.0.0.1', '127.0.0.1.', '10.1.2.3',
    '192.168.1.1', '172.16.0.1', '172.31.9.9', '169.254.169.254', '100.64.0.1', '0.0.0.0', '224.0.0.1', '192.0.2.1',
    'localhost', 'localhost.', 'a.localhost', 'router.lan', 'nas.local', '::1', '[::]', 'fe80::1', 'fd00::1',
    '::ffff:127.0.0.1', '64:ff9b::7f00:1', '2002:7f00:1::', '2001:db8::1'],
  http: ['http://example.com'], port: ['example.com:22'],
  invalid: ['', 'https://', 'https://u:p@example.com', 'ftp://example.com', 'a b.com', 'x'.repeat(300)] };
for (const [why, list] of Object.entries(bad)) for (const i of list)
  assert.throws(() => p(i), e => e.message === why || (i.startsWith('ftp') && e instanceof Error), `${i} should be ${why}`);
import { LANGS, T } from './i18n.js';
for (const l of Object.keys(LANGS)) assert.deepEqual(Object.keys(T[l]).sort(), Object.keys(T.en).sort(), 'missing strings: ' + l);
console.log('ok');

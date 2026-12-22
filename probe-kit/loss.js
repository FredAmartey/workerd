import { connect } from 'cloudflare:sockets';
const st = (p) => Promise.race([p.then(() => 'resolved', (e) => 'REJECTED ' + String(e)), scheduler.wait(15000).then(() => 'pending')]);
async function run(id, label, port, drain, close) {
  const s = connect('127.0.0.1:' + port); await s.opened;
  const w = s.writable.getWriter(); const wrote = st(w.write(new Uint8Array(8 << 20).fill(id.charCodeAt(0))));
  if (drain) for await (const _ of s.readable) {}
  const c = close ? st(s.close()) : 'n/a';
  console.log(`${id} ${label} | write: ${await wrote} | closed: ${await st(s.closed)} | close(): ${await c}`);
}
export default { async test() { await Promise.all([
  run('a', 'EOF then close()', 18951, true, true),
  run('b', 'EOF, no close()', 18951, true, false),
  run('c', 'close() with no EOF', 18952, false, true),
]); } };

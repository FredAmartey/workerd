const st = (p) => Promise.race([p.then(() => 'resolved', (e) => 'REJECTED ' + String(e).slice(0, 60)), scheduler.wait(5000).then(() => 'pending')]);
const N = 1 << 20; const got = {};
// in-process peer: ends its side at once, keeps reading
export default { async connect(s) {
  const id = String((await s.opened).localAddress); got[id] = 'opened';
  if (!id.startsWith('open')) await s.writable.close();
  got[id] = 'closed own side';
  let n = 0;
  try { for await (const c of s.readable) { n += c.byteLength; got[id] = n + ' (no eof)'; await scheduler.wait(1); } got[id] = n + ' eof'; } catch (e) { got[id] = n + ' err ' + String(e).slice(0, 60); }
} };
async function run(env, id, label, f) {
  const s = env.SELF.connect(id + ':1'); await s.opened; const out = {};
  const w = s.writable.getWriter(); out.write = st(w.write(new Uint8Array(N)));
  await f(s, w, out); out.closed = st(s.closed);
  const r = []; for (const k in out) r.push(k + ' ' + await out[k]);
  await scheduler.wait(300); console.log(`${label} | ${r.join(' | ')} | peer got ${got[id + ':1'] ?? JSON.stringify(got)}`);
}
const drain = async (s) => { for await (const _ of s.readable) {} };
export const t = { async test(c, env) { await Promise.all([
  run(env, 'a', '1 EOF, close()          ', async (s, w, o) => { await drain(s); o.close = st(s.close()); }),
  run(env, 'b', '2 EOF, no close()       ', async (s, w, o) => { await drain(s); }),
  run(env, 'open1', '3 no EOF, close()       ', async (s, w, o) => { o.close = st(s.close()); }),
  run(env, 'open2', '4 writer.close, close() ', async (s, w, o) => { o.wclose = st(w.close()); o.close = st(s.close()); }),
  run(env, 'c', '5 EOF, wr.close, close()', async (s, w, o) => { await drain(s); o.wclose = st(w.close()); o.close = st(s.close()); }),
  run(env, 'd', '6 wr.close, EOF, close()', async (s, w, o) => { o.wclose = st(w.close()); await drain(s); o.close = st(s.close()); }),
]); } };

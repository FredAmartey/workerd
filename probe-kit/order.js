const st = (p) => Promise.race([p.then(() => 'resolved', (e) => 'REJECTED ' + String(e).slice(0, 60)), scheduler.wait(2500).then(() => 'pending')]);
const got = {};
export default { async connect(s) { const id = String((await s.opened).localAddress); got[id] = 0; await s.writable.close(); for await (const c of s.readable) got[id] += c.byteLength; got[id] += ' eof'; } };
async function run(env, id, label, big, f) {
  const s = env.SELF.connect(id + ':1'); await s.opened; const o = {};
  const w = s.writable.getWriter(); if (big) o.write = st(w.write(new Uint8Array(1 << 18)));
  await f(s, w, o); o.closed = st(s.closed);
  const r = []; for (const k in o) r.push(k + ' ' + await o[k]); await scheduler.wait(50);
  console.log(`${label} | ${r.join(' | ')} | got ${got[id + ':1']}`);
}
const hop = async (n) => { for (let i = 0; i < n; i++) await null; };
export const t = { async test(c, env) { const all = [];
  for (const big of [0, 1]) {
    for (const h of [0, 1, 2, 3, 4, 6]) all.push(run(env, `r${big}${h}`, `read() done, ${h} hops, big=${big}`, big, async (s, w, o) => { const r = s.readable.getReader(); while (!(await r.read()).done); await hop(h); o.close = st(s.close()); }));
    all.push(run(env, `p${big}`, `sync in then(), big=${big}`, big, (s, w, o) => s.readable.getReader().read().then(() => { o.close = st(s.close()); })));
  }
  await Promise.all(all); } };

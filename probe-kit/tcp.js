import { connect } from 'cloudflare:sockets';
const st = (p) => Promise.race([p.then(() => 'resolved', (e) => 'REJECTED ' + String(e)), scheduler.wait(1500).then(() => 'pending')]);
async function run(label, port, fn, opts) { try { await run1(label, port, fn, opts); } catch (e) { console.log(label + ' | probe threw ' + e); } }
async function run1(label, port, fn, opts) {
  const s = connect('127.0.0.1:' + port, opts); await s.opened;
  let c; try { c = await fn(s); } catch (e) { c = Promise.reject(e); }
  const [closed, close] = await Promise.all([st(s.closed), c ? st(c) : 'resolved or not called']);
  console.log(`${label} | closed: ${closed} | close(): ${close}`);
}
const drain = async (s) => { for await (const _ of s.readable) {} };
export default { async test() {
  await Promise.all([
    run('A read to EOF, close()', 18911, async (s) => { await drain(s); return s.close(); }),
    run('B read to EOF, no close()', 18911, async (s) => { await drain(s); }),
    run('C read to EOF, wait 100ms, close()', 18911, async (s) => { await drain(s); await scheduler.wait(100); return s.close(); }),
    run('D write bye, read to EOF, close() (pg)', 18913, async (s) => { const w = s.writable.getWriter(); await w.write(new Uint8Array(3)); w.releaseLock(); await drain(s); return s.close(); }),
    run('E halfOpen, EOF, close()', 18911, async (s) => { await drain(s); return s.close(); }, { allowHalfOpen: true }),
    run('F close() before EOF', 18914, async (s) => s.close()),
    run('G peer resets, close()', 18912, async (s) => { await drain(s).catch(() => {}); return s.close(); }),
    run('H writer.close() after EOF', 18911, async (s) => { await drain(s); return s.writable.close(); }),
    run('I close() twice after EOF', 18911, async (s) => { await drain(s); s.close().catch(() => {}); return s.close(); }),
    run('J stuck write, EOF, close(), then RST', 18915, async (s) => { s.writable.getWriter().write(new Uint8Array(16 << 20)).catch(() => {}); await drain(s); return s.close(); }),
    run('K stuck write, writer.close(), close(), then RST', 18916, async (s) => { const w = s.writable.getWriter(); w.write(new Uint8Array(16 << 20)).catch(() => {}); w.close().catch(() => {}); return s.close(); }),
    run('L stuck write, close(), then RST', 18916, async (s) => { s.writable.getWriter().write(new Uint8Array(16 << 20)).catch(() => {}); return s.close(); }),
  ]);
} };

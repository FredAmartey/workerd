const net = require('net'); const N = 8 << 20;
// half-open server: sends its FIN right away, then keeps reading slowly and counts what arrives
const mk = (port, fin) => net.createServer({ allowHalfOpen: true }, (s) => { let n = 0, id = '?';
  s.on('error', (e) => console.log(port, id, 'server saw error', e.code, n));
  s.on('data', (d) => { if (id === '?') id = String.fromCharCode(d[0]); n += d.length; s.pause(); setTimeout(() => s.resume(), 2); });
  s.on('end', () => { console.log(port, id, 'server got', n, 'of', N, n === N ? 'ALL' : 'LOST ' + (N - n)); s.end(); });
  fin ? s.end('hi') : s.write('hi');
}).listen(port, '127.0.0.1');
mk(18951, true); mk(18952, false);

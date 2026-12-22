const net = require('net');
const on = (p, f) => net.createServer((s) => { s.on('error', () => {}); f(s); }).listen(p, '127.0.0.1');
on(18911, (s) => s.end('ping'));
on(18912, (s) => { s.write('ping'); setTimeout(() => s.resetAndDestroy(), 50); });
on(18913, (s) => { s.on('data', () => s.end('bye')); });
on(18914, (s) => { s.write('ping'); });
// ends its side, never reads, then resets the connection while the client's write is stuck
const stuck = (port, fin) => net.createServer({ allowHalfOpen: true, pauseOnConnect: true }, (s) => { s.on('error', () => {}); if (fin) s.end('x'); setTimeout(() => s.resetAndDestroy(), 400); }).listen(port, '127.0.0.1');
stuck(18915, true); stuck(18916, false);

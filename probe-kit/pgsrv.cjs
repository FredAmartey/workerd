// Speaks just enough of the Postgres protocol: logs a client in, and when a query arrives answers as
// pg_terminate_backend() does (FATAL 57P01) and ends the connection.
const net = require('net');
const msg = (t, b) => { const h = Buffer.alloc(5); h.write(t); h.writeInt32BE(b.length + 4, 1); return Buffer.concat([h, b]); };
const ready = msg('Z', Buffer.from('I')), ok = msg('R', Buffer.from([0, 0, 0, 0]));
const fatal = msg('E', Buffer.from('SFATAL\0VFATAL\0C57P01\0Mterminating connection due to administrator command\0\0'));
net.createServer((s) => { let started = false; s.on('error', () => {});
  s.on('data', (d) => { if (!started) { started = true; return void s.write(Buffer.concat([ok, ready])); } if (d[0] === 0x51) s.end(fatal); });
}).listen(18961, '127.0.0.1', () => console.log('pg up'));

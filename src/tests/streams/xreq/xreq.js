// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

import { deepStrictEqual } from 'node:assert';

const pipes = new Map();

const js = () => new ReadableStream({});
const native = () => {
  const { readable, writable } = new IdentityTransformStream();
  return Object.assign(readable, { keep: writable.getWriter() });
};
const sinks = {
  js: () => new WritableStream({}),
  native: () => new IdentityTransformStream().writable,
};

export default {
  async fetch(req) {
    const url = new URL(req.url);
    const id = url.searchParams.get('id');
    if (url.pathname === '/abort') {
      pipes.get(id).abort(new Error('stop ' + id));
      return new Response('ok');
    }
    const [from, to] = id.split('-');
    const ac = new AbortController();
    pipes.set(id, ac);
    const rs = from === 'js' ? js() : native();
    const ws = sinks[to]();
    let out = 'pending';
    rs.pipeTo(ws, { signal: ac.signal }).then(
      () => (out = 'done'),
      (e) => (out = e.message)
    );
    for (let i = 0; i < 50 && out === 'pending'; i++) await scheduler.wait(20);
    return Response.json([out, rs.locked, ws.locked]);
  },
};

export const crossRequestAbort = {
  async test(_, env) {
    for (const id of ['js-js', 'js-native', 'native-js']) {
      const started = env.SELF.fetch('http://x/pipe?id=' + id);
      await scheduler.wait(100);
      await (await env.SELF.fetch('http://x/abort?id=' + id)).text();
      deepStrictEqual(await (await started).json(), ['stop ' + id, false, false], id);
    }
  },
};

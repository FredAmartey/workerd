// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

// A pipe aborted while it waits on a read, and the chunk that reaches the
// source afterwards. The spec writes a chunk read before the shutdown's
// action and waits for its write; once the pipe has released the source,
// later chunks stay readable. Every await is bounded.
//
// DIVERGENCES: a chunk that arrives while the abort waits for an in-flight
// write is written on TypeScript (spec); C++ has not read it, and it stays
// in the source (ledger #14). With no write in flight both settle the pipe
// and a later chunk stays readable (spec), but C++ can't take a read back
// from a native source: with preventCancel, that pipe and its read stay
// pending until a chunk arrives, which is dropped (ledger #15). Without
// pipe_to_abort_pending_read, every C++ pipe tested here does that.
//
// PARITY OF NONCONFORMANCE: a chunk enqueued in the abort's turn, with no
// write in flight, is lost from both ends on both implementations. The spec
// writes it: its read steps run synchronously, before the shutdown finishes
// waiting. TypeScript delivers the read result asynchronously, after the
// wait has already ended.

import { strictEqual, deepStrictEqual } from 'node:assert';
import { pipeToAbortPendingRead, usingTsImpl } from 'which-impl';

const outcomeOf = (p, ms = 250) =>
  Promise.race([
    p.then(
      (v) => ({ state: 'fulfilled', value: v }),
      (e) => ({ state: 'rejected', reason: e })
    ),
    scheduler.wait(ms).then(() => ({ state: 'pending' })),
  ]);

const pushSource = (initial = []) => {
  let controller;
  const canceled = [];
  const stream = new ReadableStream({
    start(c) {
      controller = c;
      for (const chunk of initial) c.enqueue(chunk);
    },
    cancel(reason) {
      canceled.push(reason);
    },
  });
  return { stream, canceled, enqueue: (chunk) => controller.enqueue(chunk) };
};

const nativeSource = () => {
  const { readable, writable } = new IdentityTransformStream();
  const writer = writable.getWriter();
  return { stream: readable, enqueue: (chunk) => writer.write(chunk) };
};

// A sink whose writes each stay in flight until released, in order.
const gatedSink = (strategy) => {
  const wrote = [];
  const aborted = [];
  const gates = [];
  const stream = new WritableStream(
    {
      write(chunk) {
        wrote.push(chunk);
        return new Promise((resolve) => gates.push(resolve));
      },
      abort(reason) {
        aborted.push(reason);
      },
    },
    strategy
  );
  return { stream, wrote, aborted, releaseNext: () => gates.shift()() };
};

// Reads up to `count` values, stopping at a read that stays pending.
const readValues = async (stream, count) => {
  const reader = stream.getReader();
  const values = [];
  for (let i = 0; i < count; i++) {
    const read = await outcomeOf(reader.read());
    if (read.state !== 'fulfilled' || read.value.done) break;
    values.push(read.value.value);
  }
  reader.releaseLock();
  return values;
};

const pipeOptions = (signal) => ({
  signal,
  preventAbort: true,
  preventCancel: true,
});

// With a destination highWaterMark of 2 the pipe reads again while chunk
// 0's write is in flight. On TypeScript a chunk reaching that read during
// the abort's wait is written, and the pipe settles only once that write
// has too (ledger #14).
export const lateChunkDuringShutdownWait = {
  async test() {
    const source = pushSource([0]);
    const sink = gatedSink({ highWaterMark: 2 });
    const ac = new AbortController();
    const reason = new Error('stop');
    const pipeP = source.stream.pipeTo(sink.stream, pipeOptions(ac.signal));
    await scheduler.wait(10);
    deepStrictEqual(sink.wrote, [0]);
    ac.abort(reason);
    await scheduler.wait(10);
    source.enqueue('late');
    await scheduler.wait(10);
    sink.releaseNext();
    await scheduler.wait(10);
    if (usingTsImpl) {
      deepStrictEqual(sink.wrote, [0, 'late']);
      strictEqual((await outcomeOf(pipeP, 10)).state, 'pending');
      sink.releaseNext();
    } else {
      deepStrictEqual(sink.wrote, [0]);
    }
    const outcome = await outcomeOf(pipeP);
    strictEqual(outcome.state, 'rejected');
    strictEqual(outcome.reason, reason);
    const remaining = usingTsImpl ? [] : ['late'];
    deepStrictEqual(await readValues(source.stream, 1), remaining);
  },
};

// No write in flight: the abort's wait ends before a chunk enqueued in the
// abort's turn reaches the pipe, so the chunk is neither written nor left
// in the source.
export const lateChunkInAbortTurnIsLost = {
  async test() {
    const source = pushSource();
    const sink = gatedSink();
    const ac = new AbortController();
    const reason = new Error('stop');
    const pipeP = source.stream.pipeTo(sink.stream, pipeOptions(ac.signal));
    await scheduler.wait(10);
    ac.abort(reason);
    source.enqueue('late');
    const outcome = await outcomeOf(pipeP);
    strictEqual(outcome.state, 'rejected');
    strictEqual(outcome.reason, reason);
    deepStrictEqual(sink.wrote, []);
    deepStrictEqual(await readValues(source.stream, 1), []);
  },
};

// No write in flight, and no chunk ever arrives: the abort alone ends the
// pipe. Without pipe_to_abort_pending_read, C++ does nothing.
export const idleAbortEndsPipe = {
  async test() {
    for (const [name, source, sink] of [
      ['JS to JS', pushSource(), gatedSink()],
      [
        'JS to native',
        pushSource(),
        { stream: new IdentityTransformStream().writable },
      ],
      ['native to JS', nativeSource(), gatedSink()],
    ]) {
      const ac = new AbortController();
      const reason = new Error('stop');
      const pipeP = source.stream.pipeTo(sink.stream, { signal: ac.signal });
      await scheduler.wait(10);
      ac.abort(reason);
      const outcome = await outcomeOf(pipeP, 50);
      const ended = pipeToAbortPendingRead;
      strictEqual(outcome.state, ended ? 'rejected' : 'pending', name);
      strictEqual(outcome.reason, ended ? reason : undefined, name);
      strictEqual(source.stream.locked, !ended, name);
      strictEqual(sink.stream.locked, !ended, name);
      const reasons = ended ? [reason] : [];
      if (source.canceled) deepStrictEqual(source.canceled, reasons, name);
      if (sink.aborted) deepStrictEqual(sink.aborted, reasons, name);
    }
  },
};

// The same with preventAbort and preventCancel: the source keeps the chunk
// that arrives a turn after the abort, and the destination stays writable.
// Without pipe_to_abort_pending_read, C++'s pipe is still reading and drops
// the chunk.
export const lateChunkAfterIdleAbort = {
  async test() {
    const source = pushSource();
    const sink = gatedSink();
    const ac = new AbortController();
    const reason = new Error('stop');
    const pipeP = source.stream.pipeTo(sink.stream, pipeOptions(ac.signal));
    await scheduler.wait(10);
    ac.abort(reason);
    await scheduler.wait(10);
    strictEqual(
      (await outcomeOf(pipeP, 10)).state,
      pipeToAbortPendingRead ? 'rejected' : 'pending'
    );
    strictEqual(source.stream.locked, !pipeToAbortPendingRead);
    source.enqueue('late');
    const outcome = await outcomeOf(pipeP);
    strictEqual(outcome.state, 'rejected');
    strictEqual(outcome.reason, reason);
    deepStrictEqual(sink.wrote, []);
    const remaining = pipeToAbortPendingRead ? ['late'] : [];
    deepStrictEqual(await readValues(source.stream, 1), remaining);
  },
};

export const lateChunkAfterIdleAbortToNative = {
  async test() {
    const source = pushSource();
    const { readable, writable } = new IdentityTransformStream();
    const ac = new AbortController();
    const reason = new Error('stop');
    const pipeP = source.stream.pipeTo(writable, pipeOptions(ac.signal));
    await scheduler.wait(10);
    ac.abort(reason);
    strictEqual((await outcomeOf(pipeP)).reason, reason);
    source.enqueue('late');
    deepStrictEqual(await readValues(source.stream, 1), ['late']);
    const writer = writable.getWriter();
    const [read] = await Promise.all([
      outcomeOf(readable.getReader().read()),
      outcomeOf(writer.write(new Uint8Array([1]))),
    ]);
    deepStrictEqual(read.value, { value: new Uint8Array([1]), done: false });
  },
};

// C++ can't take the read back from a native source, so with preventCancel
// the pipe waits for it (ledger #15).
export const lateChunkAfterIdleAbortFromNative = {
  async test() {
    const source = nativeSource();
    const sink = gatedSink();
    const ac = new AbortController();
    const reason = new Error('stop');
    const pipeP = source.stream.pipeTo(sink.stream, pipeOptions(ac.signal));
    await scheduler.wait(10);
    ac.abort(reason);
    strictEqual(
      (await outcomeOf(pipeP, 10)).state,
      usingTsImpl ? 'rejected' : 'pending'
    );
    strictEqual(source.stream.locked, !usingTsImpl);
    const writes = [1, 2].map((n) => source.enqueue(new Uint8Array([n])));
    const outcome = await outcomeOf(pipeP);
    strictEqual(outcome.state, 'rejected');
    strictEqual(outcome.reason, reason);
    deepStrictEqual(sink.wrote, []);
    const next = new Uint8Array([usingTsImpl ? 1 : 2]);
    deepStrictEqual(await readValues(source.stream, 1), [next]);
    await source.stream.cancel();
    await Promise.allSettled(writes);
  },
};

// The aborted pipe's read completes after another pipe has taken the
// destination. Its chunk must not reach that pipe.
export const abortedReadDoesNotReachNextPipe = {
  async test() {
    const first = pushSource();
    const second = pushSource(['second']);
    const sink = gatedSink();
    const ac = new AbortController();
    const firstP = first.stream.pipeTo(sink.stream, pipeOptions(ac.signal));
    await scheduler.wait(10);
    ac.abort(new Error('stop'));
    const secondP = (async () => {
      while (sink.stream.locked) await null;
      return second.stream.pipeTo(sink.stream);
    })();
    first.enqueue('first');
    strictEqual((await outcomeOf(firstP)).state, 'rejected');
    await scheduler.wait(10);
    deepStrictEqual(sink.wrote, ['second']);
    strictEqual((await outcomeOf(secondP, 10)).state, 'pending');
  },
};

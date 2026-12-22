// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

// Entry point for piping-cpp-legacy-abort.wd-test: the tests whose C++
// outcome depends on pipe_to_abort_pending_read, which each assert the
// side their cell's flags select.

export {
  idleAbortEndsPipe,
  lateChunkAfterIdleAbort,
} from 'shutdown-pending-read';

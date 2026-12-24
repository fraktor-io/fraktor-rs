// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::end_wait::EndWait;
use super::TerminationFuture;
use crate::kernel::actor::actor_system::ActorSystem;

use core::hint;
use core::time::Duration;

impl ActorSystem {
  /// Starts the end of the system and drives it on the calling context until
  /// no work is left, then returns its end.
  ///
  /// An extension of the original: [`terminate`](Self::terminate) only starts
  /// the end, as Pekko's does, and this also does the driving that Pekko's
  /// dispatcher threads would do, the work of the dispatcher pools included.
  /// While a thread of a pool still runs an actor, the call sleeps until that
  /// run ends, without a limit. Inside the system's own work, such as an
  /// actor's `receive`, it does not wait for other threads.
  ///
  /// It returns when no work is left, so the returned future is not complete
  /// while something waits for an answer that has not arrived: a termination
  /// hook, or a task of an earlier phase of the coordinated shutdown. A
  /// caller that does not use it sees no change.
  pub fn terminate_and_run(&mut self) -> TerminationFuture {
    let end = self.terminate();
    self.executor.fire_due_tasks_around(|| self.wait_for_the_end(|| false));
    end
  }

  /// Moves the end of the system on until nothing is left that can. While only
  /// work of other contexts can, it sleeps, without a limit, unless `enough`
  /// holds.
  pub(crate) fn wait_for_the_end(&self, enough: impl Fn() -> bool) {
    // A platform without a signal cannot put the caller to sleep.
    while !EndWait::new(self).run(&enough) {
      hint::spin_loop();
    }
  }

  /// Waits up to `limit` for a pooled system to finish terminating on its own
  /// threads during `Drop`.
  pub(crate) fn wait_for_pooled_drop(&self, limit: Duration) -> bool {
    EndWait::new(self).wait_for_pooled_drop(limit)
  }

  /// Drives a caller-driven system's termination as far as it goes during
  /// `Drop`, bounded by `limit` when the host has a wait clock.
  pub(crate) fn wait_for_bounded_drop(&self, limit: Duration) -> bool {
    EndWait::new(self).run_bounded(limit)
  }
}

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

use super::TerminationFuture;
use crate::kernel::actor::actor_system::ActorSystem;

use core::hint;
impl ActorSystem {
  /// Starts the end of the system and drives it on the calling context until
  /// no work is left, then returns its end.
  ///
  /// An extension of the original: [`terminate`](Self::terminate) only starts
  /// the end, as Pekko's does, and this also does the driving that Pekko's
  /// dispatcher threads would do, the work of the dispatcher pools included.
  /// It returns when no work is left, so the returned future is not complete
  /// while something waits for an answer that has not arrived: a termination
  /// hook, or a task of an earlier phase of the coordinated shutdown. A
  /// caller that does not use it sees no change.
  pub fn terminate_and_run(&mut self) -> TerminationFuture {
    let end = self.terminate();
    self.executor.fire_due_tasks_around(|| self.drain_end_until_idle());
    while self.is_terminated() && !end.is_completed() && !self.executor.is_in_deferred_completion() {
      hint::spin_loop();
    }
    end
  }
}

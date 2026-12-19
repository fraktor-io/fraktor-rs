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

//! The waker of a thread parked by [`StdBlockingWait`](crate::StdBlockingWait).

use std::{sync::Arc, task::Wake, thread::Thread};

/// Unparks the thread waiting in [`StdBlockingWait::until`](crate::StdBlockingWait::until).
pub(crate) struct ThreadUnparker {
  thread: Thread,
}

impl ThreadUnparker {
  pub(crate) const fn new(thread: Thread) -> Self {
    Self { thread }
  }
}

impl Wake for ThreadUnparker {
  fn wake(self: Arc<Self>) {
    self.thread.unpark();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.thread.unpark();
  }
}

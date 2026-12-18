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

//! A one-shot completion signal backed by a condition variable.

use std::sync::{Condvar, Mutex};

use fraktor_actor_port::CompletionSignal;

#[derive(Default)]
pub(crate) struct CondvarCompletionSignal {
  completed: Mutex<bool>,
  wakeup: Condvar,
}

impl CompletionSignal for CondvarCompletionSignal {
  fn notify(&self) {
    *self.completed.lock().unwrap_or_else(|poison| poison.into_inner()) = true;
    self.wakeup.notify_all();
  }

  fn wait(&self) {
    let completed = self.completed.lock().unwrap_or_else(|poison| poison.into_inner());
    drop(self.wakeup.wait_while(completed, |completed| !*completed).unwrap_or_else(|poison| poison.into_inner()));
  }
}

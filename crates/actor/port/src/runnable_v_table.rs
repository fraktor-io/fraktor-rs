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

//! What a task does with its address.

/// The two functions that know what is at the address of a
/// [`Runnable`](crate::runnable::Runnable).
///
/// Either of them uses the address up, and a `Runnable` calls one of them, once.
/// Each may be called on any thread.
#[derive(Debug)]
pub struct RunnableVTable {
  /// Runs the task and releases what the address stands for, also when the task
  /// panics.
  pub run: unsafe fn(*const ()),
  /// Releases what the address stands for without running the task.
  pub drop: unsafe fn(*const ()),
}

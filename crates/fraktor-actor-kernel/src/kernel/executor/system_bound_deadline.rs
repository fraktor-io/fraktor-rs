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

use alloc::boxed::Box;

/// A deadline that rides on a system's scheduler outside the system's own
/// timer table, such as an ask's, which the system's termination ends.
///
/// Pekko's scheduler close runs only the tasks that are `TaskRunOnClose`, and
/// an ask's timeout is not one, so the ask stays pending after its system
/// terminates (`LightArrayRevolverScheduler.scala` L188-210,
/// `pattern/AskSupport.scala` L727-741).
pub(crate) trait SystemBoundDeadline: Send + Sync {
  /// Returns whether what the deadline belongs to is gone, so the system can
  /// forget it.
  fn is_gone(&self) -> bool;

  /// Ends the deadline with its system: one that is not due is discarded and
  /// never runs, and one that is due returns its expiry, which the system runs
  /// after it has judged all its deadlines.
  fn end_with_system(&self) -> Option<Box<dyn FnOnce() + Send>>;
}

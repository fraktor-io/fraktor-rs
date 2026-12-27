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

//! What a dispatcher reports about a mailbox that got no thread.

use fraktor_actor_port::thread::NoThread;

use super::SecondRefusal;

/// Why a mailbox or a ticket that was handed to an executor has no thread.
pub(crate) enum HandOverFailure {
  /// The executor refused it twice.
  RejectedTwice(SecondRefusal),
  /// The executor keeps it, and runs it once a later task has brought a thread.
  /// `Dispatcher.registerForExecution` does not catch this one, so the mailbox stays
  /// scheduled and is not handed over again (`Dispatcher.scala:146-171`).
  Kept(NoThread),
}

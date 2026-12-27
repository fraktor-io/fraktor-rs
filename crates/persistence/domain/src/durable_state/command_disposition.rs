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

//! Where the command of an effect goes.

/// What happens to the command once its handler has returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandDisposition {
  /// The handler used it up.
  Consumed,
  /// It goes to the event stream as an unhandled message.
  Unhandled,
  /// It goes to the user stash.
  Stashed,
}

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

//! Public command protocol of a typed receptionist.

use core::fmt;

use crate::receptionist::CommandKind;

/// A command created by a registration, deregistration, find or subscribe
/// factory on [`Receptionist`](crate::receptionist::Receptionist).
#[derive(Clone, PartialEq, Eq)]
pub struct ReceptionistCommand(pub(crate) CommandKind);

/// Renders the concrete message, as Pekko renders its case classes.
impl fmt::Debug for ReceptionistCommand {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(&self.0, f)
  }
}

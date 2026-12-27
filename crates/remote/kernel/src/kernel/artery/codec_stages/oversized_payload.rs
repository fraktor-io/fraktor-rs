// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The cause in the log of an oversized message (`OversizedPayloadException`, Codecs.scala:185-191).

use core::fmt::{Display, Formatter, Result};

use alloc::string::String;

/// Says why the message was discarded.
#[derive(Debug)]
pub(super) struct OversizedPayload(pub(super) String);

impl Display for OversizedPayload {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    f.write_str(&self.0)
  }
}

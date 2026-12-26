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

//! The question for one more system materializer with attributes (`MaterializerGuardian.scala:37`).

use crate::kernel::attributes::Attributes;

/// Asks [`MaterializerGuardian`](super::MaterializerGuardian) to start a materializer whose
/// `attributes` override the default ones.
pub(crate) struct StartMaterializerWithAttributes {
  pub(super) attributes: Attributes,
}

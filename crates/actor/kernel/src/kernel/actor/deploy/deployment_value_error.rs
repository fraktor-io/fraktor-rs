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

//! Why a value of a deployment section cannot be read.

use core::{error::Error, fmt};

/// The refusal of [`DeploymentValue::as_text`](super::DeploymentValue::as_text) and of the other readers there, and
/// of [`DeploymentSection::setting`](super::DeploymentSection::setting).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DeploymentValueError {
  /// The value holds a substitution, which only resolving the configuration replaces.
  ///
  /// Mirrors `ConfigException.NotResolved`.
  NotResolved,
  /// A key above the value holds a value that is no object, `null` too.
  ///
  /// Mirrors the `ConfigException.WrongType` and `ConfigException.Null` that a getter throws for such a path.
  NotAnObject,
}

impl fmt::Display for DeploymentValueError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NotResolved => f.write_str("the value holds a substitution that is not resolved"),
      | Self::NotAnObject => f.write_str("a key above the value holds a value that is no object"),
    }
  }
}

impl Error for DeploymentValueError {}

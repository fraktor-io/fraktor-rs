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

//! The errors the reading and registration of deployments return.

use alloc::string::String;
use core::fmt;

use crate::kernel::actor::error::{ConfigurationError, InvalidActorNameError};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::collections::wildcard_index::WildcardIndexError;

/// An error from building a [`Deployer`](super::Deployer) or
/// registering a [`Deploy`](super::Deploy).
///
/// Each variant mirrors the exception the original raises at the same
/// point: the port returns the error instead of throwing.
#[derive(Clone, PartialEq, Debug)]
pub enum DeployError {
  /// A path element failed validation, or was empty.
  ///
  /// Mirrors the `InvalidActorNameException` of `Deployer.deploy`.
  InvalidName(InvalidActorNameError),
  /// The wildcard index refused the pattern.
  ///
  /// Mirrors the `IllegalArgumentException` the original's index
  /// raises while a system starts.
  Index(WildcardIndexError),
  /// A value could not be read as the kind of value its key needs.
  ///
  /// Mirrors `ConfigException.WrongType` (the case of
  /// `nr-of-instances = boom` and of an out-of-range count alike).
  WrongType {
    /// The key whose value was refused.
    key: &'static str,
    /// The value as written.
    value: String,
  },
  /// A value waits for a substitution that nothing resolved.
  ///
  /// Mirrors `ConfigException.NotResolved`, which `cfg.checkValid` raises for
  /// a configuration with such a value while a system starts
  /// (`ActorSystem.scala:397`).
  NotResolved {
    /// The key of the section that holds the value.
    key: String,
    /// The path of the value in the section.
    path: String,
  },
  /// The router selection names no router this port can build.
  ///
  /// Mirrors the `IllegalArgumentException` ("Cannot instantiate
  /// router [...]") the original raises when reflection fails.
  UnsupportedRouter {
    /// The selection string that was refused.
    selection: String,
    /// The key of the section that named it.
    key: String,
  },
  /// The function registered for the router failed.
  ///
  /// Mirrors the same `IllegalArgumentException`, which keeps what the
  /// router's constructor threw as its cause (`Deployer.scala:296-318`).
  ///
  /// The original wraps every exception but an `IllegalArgumentException` and
  /// a `ConfigException`, which it throws as they are (`Deployer.scala:309`,
  /// `:314`). A factory's error has no such classes, so this variant holds
  /// each one, and `cause` tells them apart.
  ///
  /// `Display` gives the original's message without the cause, as
  /// `getMessage` does. Read `cause` for the reason.
  RouterInstantiation {
    /// The selection string that names the router.
    selection: String,
    /// The key of the section that named it.
    key: String,
    /// What the function failed with.
    cause: ActorError,
  },
  /// A resizer value failed the constructor's validation.
  ///
  /// Mirrors the `IllegalArgumentException` of `DefaultResizer`.
  InvalidResizer {
    /// The original's reason.
    reason: String,
  },
  /// The section enables both `resizer` and
  /// `optimal-size-exploring-resizer`.
  ///
  /// Mirrors the `ResizerInitializationException` of
  /// `Resizer.fromConfig`.
  ResizerInitialization {
    /// The original's message.
    reason: String,
  },
  /// A deployer that reads more than this crate's refused a section.
  ///
  /// Mirrors the `ConfigurationException` of `RemoteDeployer.parseConfig`
  /// (`RemoteDeployer.scala:43`).
  Configuration(ConfigurationError),
}

impl fmt::Display for DeployError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::InvalidName(error) => write!(formatter, "{error}"),
      | Self::Index(error) => write!(formatter, "{error}"),
      | Self::WrongType { key, value } => {
        write!(formatter, "wrong type for {key}: {value} cannot be read as a 32-bit integer")
      },
      | Self::NotResolved { key, path } => {
        write!(formatter, "[{path}] of [{key}] holds a substitution that is not resolved")
      },
      | Self::UnsupportedRouter { selection, key } | Self::RouterInstantiation { selection, key, .. } => {
        write!(formatter, "cannot instantiate router [{selection}], defined in [{key}]")
      },
      | Self::InvalidResizer { reason } | Self::ResizerInitialization { reason } => write!(formatter, "{reason}"),
      | Self::Configuration(error) => write!(formatter, "{error}"),
    }
  }
}

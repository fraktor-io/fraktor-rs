// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Why a provider has no lease for a caller.

use alloc::string::String;
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;

use crate::lease::{LeaseError, TimeoutSettingsError};

/// The failure of a lookup. It is not kept: the next lookup tries again.
#[derive(Clone, Debug)]
pub enum LeaseProviderError {
  /// The setup has no section at the path.
  ConfigurationNotFound {
    /// The path.
    config_path: String,
  },
  /// The timeouts of the section are not valid.
  InvalidTimeouts(TimeoutSettingsError),
  /// The section names no implementation (`LeaseProvider.scala:106`).
  EmptyLeaseClass,
  /// No implementation is registered under the name. Pekko fails to load the class.
  UnknownLeaseClass {
    /// The name.
    lease_class: String,
  },
  /// The implementation did not make a lease.
  CreationFailed {
    /// The name of the implementation.
    lease_class: String,
    /// Why it failed.
    cause: LeaseError,
  },
  /// The implementation looked up the lease that it was making, which would never end.
  RecursiveLookup,
  /// The provider itself could not be created.
  Extension(ExtensionError),
}

impl fmt::Display for LeaseProviderError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ConfigurationNotFound { config_path } => {
        write!(formatter, "No configuration setting found for key '{config_path}'")
      },
      | Self::InvalidTimeouts(cause) => fmt::Display::fmt(cause, formatter),
      | Self::EmptyLeaseClass => formatter.write_str("requirement failed: lease-class must not be empty"),
      | Self::UnknownLeaseClass { lease_class } => {
        write!(formatter, "no lease implementation is registered under the name [{lease_class}]")
      },
      | Self::CreationFailed { cause, .. } => fmt::Display::fmt(cause, formatter),
      | Self::RecursiveLookup => formatter.write_str("a lease implementation looked up the lease that it was making"),
      | Self::Extension(cause) => fmt::Display::fmt(cause, formatter),
    }
  }
}

impl Error for LeaseProviderError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    match self {
      | Self::InvalidTimeouts(cause) => Some(cause),
      | Self::CreationFailed { cause, .. } => Some(cause),
      | Self::Extension(cause) => Some(cause),
      | Self::ConfigurationNotFound { .. }
      | Self::EmptyLeaseClass
      | Self::UnknownLeaseClass { .. }
      | Self::RecursiveLookup => None,
    }
  }
}

impl From<TimeoutSettingsError> for LeaseProviderError {
  fn from(cause: TimeoutSettingsError) -> Self {
    Self::InvalidTimeouts(cause)
  }
}

impl From<ExtensionError> for LeaseProviderError {
  fn from(cause: ExtensionError) -> Self {
    Self::Extension(cause)
  }
}

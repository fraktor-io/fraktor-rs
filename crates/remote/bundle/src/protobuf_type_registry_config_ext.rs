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

//! Reads the allow list of Protobuf messages from a configuration
//! (`pekko.serialization.protobuf.allowed-classes`, `actor/src/main/resources/reference.conf:913-928`).

use alloc::format;

use fraktor_config_kernel::{Config, ConfigError};
use fraktor_remote_kernel::kernel::serialization::protobuf::ProtobufTypeRegistry;

/// Maps a parsed [`Config`] to a [`ProtobufTypeRegistry`].
///
/// Register the types on the result and put it into the `ActorSystemSetup`: the kernel itself never
/// sees a [`Config`].
///
/// ```
/// # use fraktor_actor as _;
/// use fraktor_config_kernel::{Config, ConfigError};
/// use fraktor_remote::ProtobufTypeRegistryConfigExt;
/// use fraktor_remote_kernel::kernel::serialization::protobuf::ProtobufTypeRegistry;
///
/// let config = Config::parse_str(
///   "pekko.serialization.protobuf.allowed-classes =
///     ${pekko.serialization.protobuf.whitelist-class} [com.example.Greeting]",
/// )?;
/// let registry = ProtobufTypeRegistry::from_config(&config)?;
/// # Ok::<_, ConfigError>(())
/// ```
pub trait ProtobufTypeRegistryConfigExt: Sized {
  /// Returns a registry without types whose allow list is
  /// `pekko.serialization.protobuf.allowed-classes` (`ProtobufSerializer.scala:120-123`).
  ///
  /// `config` is layered over the reference values of Pekko and then resolved. So a list replaces the
  /// default, and a missing key keeps it. The default list is the value of the deprecated
  /// `whitelist-class`, so a list that begins with `${pekko.serialization.protobuf.whitelist-class}`
  /// extends it, and a `whitelist-class` of its own stands in for a missing `allowed-classes`.
  ///
  /// [`Config`] has no `+=` and no substitution of a key by itself yet (#1015).
  ///
  /// # Errors
  ///
  /// Returns [`ConfigError`] when `config` cannot be resolved or the setting is no list of strings.
  fn from_config(config: &Config) -> Result<Self, ConfigError>;
}

impl ProtobufTypeRegistryConfigExt for ProtobufTypeRegistry {
  fn from_config(config: &Config) -> Result<Self, ConfigError> {
    let reference = Config::parse_str(&format!(
      "pekko.serialization.protobuf {{
        whitelist-class = {:?}
        allowed-classes = ${{pekko.serialization.protobuf.whitelist-class}}
      }}",
      Self::DEFAULT_ALLOWED_CLASSES
    ))?;
    let resolved = config.with_fallback(&reference).resolve()?;
    let allowed = resolved.get_string_list("pekko.serialization.protobuf.allowed-classes")?;
    Ok(Self::default().with_allowed_classes(allowed.iter().map(|name| name.as_str())))
  }
}

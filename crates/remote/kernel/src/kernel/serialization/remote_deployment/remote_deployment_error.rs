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

//! Why a remote deployment cannot be carried out.

use alloc::{collections::BTreeSet, format, string::String};
use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

use fraktor_actor_kernel::kernel::serialization::{SerializationError, SerializationErrorKind};

/// The refusal of a remote deployment, or of the factory for one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RemoteDeploymentError {
  /// The registry has a factory of this name already.
  AlreadyRegistered {
    /// The name that was registered twice.
    class_name: String,
  },
  /// The registry has no factory of this name, as when Pekko finds no such class
  /// (`DaemonMsgCreateSerializer.scala:184`).
  NotRegistered {
    /// The name that nobody registered.
    class_name: String,
  },
  /// The allow list is enabled and does not have the name. Mirrors
  /// `NotAllowedClassRemoteDeploymentAttemptException` (`RemoteDaemon.scala:317-322`).
  NotAllowed {
    /// The refused name.
    class_name: String,
    /// The names that the allow list has.
    allowed_class_names: BTreeSet<String>,
  },
  /// The repeated fields of the arguments differ in length (`DaemonMsgCreateSerializer.scala:232-244`).
  UnevenArguments {
    /// The number of arguments that the message states first.
    expected: usize,
    /// The first field of another length.
    field: &'static str,
    /// The length of that field.
    count: usize,
  },
  /// The factory takes no such arguments, as when Pekko finds no matching constructor.
  UnsuitableArguments {
    /// The name of the factory.
    class_name: String,
    /// The number of arguments it was given.
    count: usize,
  },
}

impl Display for RemoteDeploymentError {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    match self {
      | Self::AlreadyRegistered { class_name } => {
        write!(formatter, "An actor factory for class [{class_name}] is registered already")
      },
      | Self::NotRegistered { class_name } => {
        write!(formatter, "No actor factory is registered for class [{class_name}]")
      },
      | Self::NotAllowed { class_name, allowed_class_names } => {
        // Pekko interpolates the `Class`, not its name (`RemoteDaemon.scala:321`), which prints `class <name>`.
        write!(
          formatter,
          "Attempted to deploy Actor class: [class {class_name}], which is not allowed, allowed classes: ["
        )?;
        for (index, allowed) in allowed_class_names.iter().enumerate() {
          write!(formatter, "{}{allowed}", if index == 0 { "" } else { ", " })?;
        }
        formatter.write_str("]")
      },
      | Self::UnevenArguments { expected, field, count } => write!(
        formatter,
        "DaemonMsgCreate has [{expected}] constructor arguments but [{count}] {field}; the repeated fields must all be \
         the same length"
      ),
      | Self::UnsuitableArguments { class_name, count } => {
        write!(formatter, "The actor factory of class [{class_name}] does not take the [{count}] arguments given")
      },
    }
  }
}

impl Error for RemoteDeploymentError {}

impl From<RemoteDeploymentError> for SerializationError {
  fn from(error: RemoteDeploymentError) -> Self {
    let kind = match &error {
      | RemoteDeploymentError::NotAllowed { .. } | RemoteDeploymentError::AlreadyRegistered { .. } => {
        SerializationErrorKind::Other
      },
      | RemoteDeploymentError::UnsuitableArguments { .. } => SerializationErrorKind::IllegalArgument,
      | RemoteDeploymentError::NotRegistered { .. } | RemoteDeploymentError::UnevenArguments { .. } => {
        SerializationErrorKind::NotSerializable
      },
    };
    Self::new(kind, format!("{error}"))
  }
}

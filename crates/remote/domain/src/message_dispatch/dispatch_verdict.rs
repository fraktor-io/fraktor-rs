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

//! The decision about one message.

use super::{DispatchAction, DispatchConfig, MessageClass, RecipientClass};

/// What the dispatcher does with a message, and what it logs of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DispatchVerdict {
  /// What happens to the message.
  pub action: DispatchAction,
  /// Whether a debug entry with the text of the message comes first. A message that is dropped afterwards
  /// can have one too (`MessageDispatcher.scala:78-79`).
  pub logs_receive: bool,
  /// Whether a debug entry with the security marker tells of the drop. The error of an unknown recipient is
  /// not such an entry, and is always logged.
  pub logs_drop: bool,
}

impl DispatchVerdict {
  /// Decides as `MessageDispatcher.dispatch` does (`MessageDispatcher.scala:62-123`).
  ///
  /// In untrusted mode an actor of another system is an unknown recipient, because the guard of its case
  /// fails (`:106-121`).
  #[must_use]
  pub const fn decide(recipient: RecipientClass, message: MessageClass, config: DispatchConfig) -> Self {
    match recipient {
      | RecipientClass::RemoteDaemon => {
        if config.untrusted_mode {
          Self::dropped(DispatchAction::DropDaemonMessage, false, config)
        } else {
          Self::delivered(DispatchAction::TellDaemon, config)
        }
      },
      | RecipientClass::LocalRootGuardian => Self::decide_local(true, message, config),
      | RecipientClass::LocalOther => Self::decide_local(false, message, config),
      | RecipientClass::Remote => {
        if config.untrusted_mode {
          Self::UNKNOWN_RECIPIENT
        } else {
          Self::delivered(DispatchAction::Tell, config)
        }
      },
      | RecipientClass::Unknown => Self::UNKNOWN_RECIPIENT,
    }
  }

  const UNKNOWN_RECIPIENT: Self =
    Self { action: DispatchAction::DropUnknownRecipient, logs_receive: false, logs_drop: false };

  const fn decide_local(is_root_guardian: bool, message: MessageClass, config: DispatchConfig) -> Self {
    match message {
      | MessageClass::ActorSelection { path_trusted, inner_harmful } => {
        if config.untrusted_mode && (!path_trusted || inner_harmful || !is_root_guardian) {
          Self::dropped(DispatchAction::DropSelection, true, config)
        } else {
          Self::delivered(DispatchAction::DeliverSelection, config)
        }
      },
      | MessageClass::SystemMessage => {
        if config.untrusted_mode {
          Self::dropped(DispatchAction::DropHarmful, true, config)
        } else {
          Self::delivered(DispatchAction::SendSystemMessage, config)
        }
      },
      | MessageClass::PossiblyHarmful => {
        if config.untrusted_mode {
          Self::dropped(DispatchAction::DropHarmful, true, config)
        } else {
          Self::delivered(DispatchAction::Tell, config)
        }
      },
      | MessageClass::Ordinary => Self::delivered(DispatchAction::Tell, config),
    }
  }

  const fn delivered(action: DispatchAction, config: DispatchConfig) -> Self {
    Self { action, logs_receive: config.log_receive && config.debug_log_enabled, logs_drop: false }
  }

  const fn dropped(action: DispatchAction, received: bool, config: DispatchConfig) -> Self {
    Self {
      action,
      logs_receive: received && config.log_receive && config.debug_log_enabled,
      logs_drop: config.debug_log_enabled,
    }
  }
}

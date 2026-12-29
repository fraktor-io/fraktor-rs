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

//! Every case of the match in `MessageDispatcher.scala:62-123`.

use super::{DispatchAction, DispatchConfig, DispatchVerdict, MessageClass, RecipientClass};

const FLAGS: [bool; 2] = [false, true];

fn configs() -> impl Iterator<Item = DispatchConfig> {
  FLAGS.into_iter().flat_map(|untrusted_mode| {
    FLAGS.into_iter().flat_map(move |log_receive| {
      FLAGS.into_iter().map(move |debug_log_enabled| DispatchConfig { untrusted_mode, log_receive, debug_log_enabled })
    })
  })
}

fn selection(path_trusted: bool, inner_harmful: bool) -> MessageClass {
  MessageClass::ActorSelection { path_trusted, inner_harmful }
}

fn assert_verdict(
  recipient: RecipientClass,
  message: MessageClass,
  trusted: DispatchAction,
  untrusted: DispatchAction,
) {
  for config in configs() {
    let action = if config.untrusted_mode { untrusted } else { trusted };
    let is_unknown = action == DispatchAction::DropUnknownRecipient;
    let is_debug_drop =
      matches!(action, DispatchAction::DropDaemonMessage | DispatchAction::DropSelection | DispatchAction::DropHarmful);
    let logs_receive =
      config.log_receive && config.debug_log_enabled && !is_unknown && action != DispatchAction::DropDaemonMessage;
    let expected = DispatchVerdict { action, logs_receive, logs_drop: is_debug_drop && config.debug_log_enabled };
    assert_eq!(DispatchVerdict::decide(recipient, message, config), expected, "{recipient:?} {message:?} {config:?}");
  }
}

fn messages() -> [MessageClass; 7] {
  [
    MessageClass::Ordinary,
    MessageClass::PossiblyHarmful,
    MessageClass::SystemMessage,
    selection(false, false),
    selection(false, true),
    selection(true, false),
    selection(true, true),
  ]
}

#[test]
fn the_daemon_gets_nothing_in_untrusted_mode() {
  for message in messages() {
    let actions = (DispatchAction::TellDaemon, DispatchAction::DropDaemonMessage);
    assert_verdict(RecipientClass::RemoteDaemon, message, actions.0, actions.1);
  }
}

#[test]
fn a_remote_actor_is_an_unknown_recipient_in_untrusted_mode() {
  for message in messages() {
    assert_verdict(RecipientClass::Remote, message, DispatchAction::Tell, DispatchAction::DropUnknownRecipient);
    let nobody = DispatchAction::DropUnknownRecipient;
    assert_verdict(RecipientClass::Unknown, message, nobody, nobody);
  }
}

#[test]
fn a_local_actor_gets_no_harmful_message_in_untrusted_mode() {
  for recipient in [RecipientClass::LocalRootGuardian, RecipientClass::LocalOther] {
    assert_verdict(recipient, MessageClass::Ordinary, DispatchAction::Tell, DispatchAction::Tell);
    assert_verdict(recipient, MessageClass::PossiblyHarmful, DispatchAction::Tell, DispatchAction::DropHarmful);
    let system = DispatchAction::SendSystemMessage;
    assert_verdict(recipient, MessageClass::SystemMessage, system, DispatchAction::DropHarmful);
  }
}

#[test]
fn an_untrusted_selection_starts_at_the_root_and_is_trusted_and_harmless() {
  let deliver = DispatchAction::DeliverSelection;
  for (path_trusted, inner_harmful) in [(false, false), (false, true), (true, false), (true, true)] {
    let message = selection(path_trusted, inner_harmful);
    let at_root = if path_trusted && !inner_harmful { deliver } else { DispatchAction::DropSelection };
    assert_verdict(RecipientClass::LocalRootGuardian, message, deliver, at_root);
    assert_verdict(RecipientClass::LocalOther, message, deliver, DispatchAction::DropSelection);
  }
}

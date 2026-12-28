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

//! Checks the behavior changes of the typed hot-swap actor and swapper.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_examples::typed_hotswap_become::{hot_swap, swapper, MoodCommand, Swap};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const ANGRY: &str = "I am already angry?";
const HAPPY: &str = "I am already happy :-)";

fn foo(reply_to: &ActorRef<&'static str>) -> MoodCommand {
  MoodCommand::Foo { reply_to: reply_to.clone() }
}

fn bar(reply_to: &ActorRef<&'static str>) -> MoodCommand {
  MoodCommand::Bar { reply_to: reply_to.clone() }
}

/// Sends `commands` in order to a new actor and returns its first `expected` replies.
///
/// The actor answers in order, so a reply that should not exist shifts the ones after it.
fn replies(name: &str, commands: &[fn(&ActorRef<&'static str>) -> MoodCommand], expected: usize) -> Vec<&'static str> {
  let mut kit = ActorTestKit::new(name);
  let hot = kit.spawn_named(hot_swap(), "hot");
  let probe = kit.create_test_probe::<&'static str>();
  for command in commands {
    hot.tell(command(probe.actor_ref()));
  }
  let replies = probe.receive_messages(expected);
  kit.shutdown_test_kit();
  replies
}

#[test]
fn first_command_chooses_the_mood_without_a_reply() {
  assert_eq!(replies("typed-hotswap-foo-first", &[foo, foo, bar, bar], 2), [ANGRY, HAPPY]);
  assert_eq!(replies("typed-hotswap-bar-first", &[bar, bar, foo, foo], 2), [HAPPY, ANGRY]);
}

#[test]
fn only_a_command_for_the_current_mood_is_answered() {
  let commands = [foo, foo, foo, bar, foo, bar, bar, bar, foo, foo];
  assert_eq!(replies("typed-hotswap-moods", &commands, 5), [ANGRY, ANGRY, HAPPY, HAPPY, ANGRY]);
}

#[test]
fn swapper_returns_to_the_previous_behavior_after_each_ho() {
  let mut kit = ActorTestKit::new("typed-hotswap-swapper");
  let probe = kit.create_test_probe::<&'static str>();
  let swap = kit.spawn_named(swapper(probe.actor_ref().clone()), "swapper");
  for _ in 0..6 {
    swap.tell(Swap);
  }
  assert_eq!(probe.receive_messages(6), ["Hi", "Ho", "Hi", "Ho", "Hi", "Ho"]);
  kit.shutdown_test_kit();
}

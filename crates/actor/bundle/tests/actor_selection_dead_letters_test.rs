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

//! Regression tests for issue #166: `actor_selection_from_string` and
//! `actor_selection` anchor unparseable strings and other-system addresses at
//! `/deadLetters` per Pekko v2.0.0 (`ActorRefProvider.scala:262-278,561-563`).

use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;

use fraktor_actor_kernel::kernel::actor::actor_selection::ActorSelection;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;

const SYSTEM_NAME: &str = "ActorSelectionDeadLettersTest";

fn hash_of(selection: &ActorSelection) -> u64 {
  let mut hasher = DefaultHasher::new();
  selection.hash(&mut hasher);
  hasher.finish()
}

struct SelectFromContext;

impl Actor for SelectFromContext {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(input) = message.downcast_ref::<&'static str>() {
      let selection = context.actor_selection_from_string(input);
      context.sender().tell(selection, context.self_ref());
    }
    Ok(())
  }
}

#[test]
fn actor_system_selection_from_unparseable_or_foreign_string_is_anchored_at_dead_letters() {
  let mut spec = FraktorSpec::new(SYSTEM_NAME);
  let dead_letters = spec.system().dead_letters();
  let empty_dead_selection = ActorSelection::from_path(dead_letters.clone(), "");
  let dead_anchor_str = format!("ActorSelection[Anchor(fraktor://{SYSTEM_NAME}/deadLetters), Path(/)]");
  let dead_serialized = format!("fraktor://{SYSTEM_NAME}/deadLetters");

  let cases = [
    "pekko://sys~tem@host:2552",
    "pekko://sys\u{00A1}tem@host:2552",
    "pekko://host.a1",
    "pekko://system@1a:2552",
    "pekko://system@1.2.3.4:2552",
    "pekko://",
    "pekko:///user/a",
    "pekko://sys:2552",
    "pekko://sys@host",
    "pekko://host.1a",
    "pekko://sys[tem@host:2552",
    "a b",
  ];
  for input in cases {
    let selection = spec.system().actor_selection_from_string(input);
    assert_eq!(selection, empty_dead_selection, "selection equality failed for {input}");
    assert_eq!(hash_of(&selection), hash_of(&empty_dead_selection), "selection hash failed for {input}");
    assert_eq!(selection.to_string(), dead_anchor_str, "Display failed for {input}");
    assert_eq!(selection.to_serialization_format(), dead_serialized, "serialization failed for {input}");
  }

  let foreign_with_path = spec.system().actor_selection_from_string("pekko://OtherSystem/user/c2");
  let dead_with_path = ActorSelection::from_path(dead_letters.clone(), "user/c2");
  assert_eq!(foreign_with_path, dead_with_path);
  assert_eq!(
    foreign_with_path.to_string(),
    format!("ActorSelection[Anchor(fraktor://{SYSTEM_NAME}/deadLetters), Path(/user/c2)]")
  );
  assert_eq!(foreign_with_path.to_serialization_format(), format!("fraktor://{SYSTEM_NAME}/deadLetters/user/c2"));

  let test_actor = spec.test_actor();
  assert!(spec.system().event_stream().subscribe(Some(test_actor.clone()), EventClass::of::<DeadLetter>()));
  spec.system().actor_selection_from_string("pekko://system@1.2.3.4:2552").tell("foreign-empty", test_actor.clone());
  let letter = spec.expect_msg_type::<DeadLetter>();
  assert_eq!(letter.recipient(), &dead_letters);

  foreign_with_path.tell("foreign-path", test_actor.clone());
  let letter = spec.expect_msg_type::<DeadLetter>();
  assert_eq!(letter.recipient(), &dead_letters);

  spec.system().actor_selection_from_string("pekko://").tell("unparseable", test_actor);
  let letter = spec.expect_msg_type::<DeadLetter>();
  assert_eq!(letter.recipient(), &dead_letters);

  spec.terminate();
}

#[test]
fn actor_context_selection_from_unparseable_or_foreign_string_is_anchored_at_dead_letters() {
  let mut spec = FraktorSpec::new(SYSTEM_NAME);
  let dead_letters = spec.system().dead_letters();
  let empty_dead_selection = ActorSelection::from_path(dead_letters, "");
  let actor =
    spec.system_mut().actor_of_named(Props::new(|| SelectFromContext), "ctx-selector").expect("ctx-selector starts");

  for input in ["pekko://sys~tem@host:2552", "pekko://system@1.2.3.4:2552", "pekko://host.a1", "pekko://"] {
    actor.tell(input, spec.test_actor());
    let selection = spec.expect_msg_type::<ActorSelection>();
    assert_eq!(selection, empty_dead_selection, "context selection equality failed for {input}");
    assert_eq!(
      selection.to_string(),
      format!("ActorSelection[Anchor(fraktor://{SYSTEM_NAME}/deadLetters), Path(/)]"),
      "context Display failed for {input}"
    );
  }

  spec.terminate();
}

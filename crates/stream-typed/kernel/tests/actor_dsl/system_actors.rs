// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Names the system actors, so that a test sees an actor that a stream starts.

use std::{
  collections::BTreeSet,
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, ActorIdentity, Identify};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// How long no actor answers any more before the answers are complete.
const QUIET: Duration = Duration::from_millis(50);

/// Returns the paths of the live children of the system guardian, each of which answers an `Identify`.
pub fn system_actors(system: &ActorSystem) -> BTreeSet<String> {
  let found: Arc<Mutex<Vec<String>>> = Arc::default();
  let answers = Arc::clone(&found);
  let lent = system.downgrade();
  let listener = lent.function_ref("systemActors", move |_sender, message| {
    let actor = message.downcast_ref::<ActorIdentity>().and_then(ActorIdentity::actor_ref);
    answers.lock().expect("answers").extend(actor.map(|actor| actor.path().to_string()));
  });
  system.actor_selection_from_string("/system/*").tell(Identify::new(()), listener);
  let mut last = (0, Instant::now());
  while last.1.elapsed() < TestTimeFactor::from_env().dilated(QUIET) {
    lent.run_until_idle();
    let count = found.lock().expect("answers").len();
    if count != last.0 {
      last = (count, Instant::now());
    }
    thread::yield_now();
  }
  let names = found.lock().expect("answers").drain(..).collect();
  names
}

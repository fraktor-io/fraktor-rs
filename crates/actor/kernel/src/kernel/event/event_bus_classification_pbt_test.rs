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

use alloc::{boxed::Box, vec::Vec};
use core::{iter::once, mem::replace};

use super::event_bus_classification_mbt_test::{Command, Kind, Outcome, World, CHANNELS, SUBSCRIBERS};

const SEEDS: [u64; 4] = [0x1544, 0x74ed_c917, 0x9e37_79b9_7f4a_7c15, 0xd1b5_4a32_d192_ed03];
const STEPS: usize = 128;

struct Rng(u64);

impl Rng {
  fn pick(&mut self, limit: usize) -> usize {
    self.0 ^= self.0 << 13;
    self.0 ^= self.0 >> 7;
    self.0 ^= self.0 << 17;
    (self.0 % limit as u64) as usize
  }

  fn command(&mut self, events: usize) -> Command {
    match self.pick(3) {
      | 0 => Command::Subscribe(self.pick(SUBSCRIBERS), self.pick(CHANNELS)),
      | 1 => Command::Unsubscribe(self.pick(SUBSCRIBERS), self.pick(CHANNELS)),
      | _ => Command::Publish(self.pick(events)),
    }
  }
}

#[derive(Default)]
struct Reference {
  registered: [[bool; SUBSCRIBERS]; CHANNELS],
}

impl Reference {
  fn apply(&mut self, command: Command, kind: Kind) -> Outcome {
    match command {
      | Command::Subscribe(s, c) => {
        Outcome { changed: !replace(&mut self.registered[c][s], true), ..Outcome::default() }
      },
      | Command::Unsubscribe(s, c) => {
        Outcome { changed: replace(&mut self.registered[c][s], false), ..Outcome::default() }
      },
      | Command::Publish(event) => Outcome { deliveries: self.deliveries(event, kind), ..Outcome::default() },
      | Command::StopSubscriber(_) | Command::StopClassifier(_) => panic!("lifecycle command in subscription property"),
    }
  }

  fn deliveries(&self, event: usize, kind: Kind) -> Vec<usize> {
    let channels = match (kind, self.registered.get(event)) {
      | (_, Some(row)) => row.as_slice(),
      | (Kind::Scanning, None) => self.registered.as_flattened(),
      | (Kind::Lookup | Kind::Managed, None) => &[],
    };
    let mut delivered: Vec<_> = channels
      .iter()
      .enumerate()
      .filter(|(_, registered)| **registered)
      .map(|(index, _)| index % SUBSCRIBERS)
      .collect();
    delivered.sort_unstable();
    delivered
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Difference {
  step: usize,
  command: Command,
  check: Command,
  expected: Outcome,
  actual: Outcome,
}

fn check_sequence(
  kind: Kind,
  seed: u64,
  mut drive: impl FnMut(&mut World, Command) -> Outcome,
) -> Result<(), Box<Difference>> {
  let mut bus = World::new(kind);
  let mut reference = Reference::default();
  let mut generator = Rng(seed);
  let events = if matches!(kind, Kind::Managed) { CHANNELS } else { CHANNELS + 1 };
  for step in 0..STEPS {
    let command = generator.command(events);
    // Probe every route after each command so removing the wrong pair cannot
    // go unnoticed because the generator publishes elsewhere next.
    for check in once(command).chain((0..events).map(Command::Publish)) {
      let expected = reference.apply(check, kind);
      let actual = drive(&mut bus, check);
      if expected != actual {
        return Err(Box::new(Difference { step, command, check, expected, actual }));
      }
    }
  }
  Ok(())
}

#[test]
fn event_bus_classification_pbt_matches_the_reference() {
  for kind in [Kind::Lookup, Kind::Scanning, Kind::Managed] {
    for seed in SEEDS {
      assert_eq!(check_sequence(kind, seed, World::apply), Ok(()), "{kind:?}, seed {seed:#x}");
    }
  }
}

#[test]
fn event_bus_classification_pbt_rejects_removing_other_channels() {
  let mut remove_other_channels = |bus: &mut World, command| {
    let outcome = bus.apply(command);
    if let (true, Command::Unsubscribe(s, c)) = (outcome.changed, command) {
      bus.apply(Command::Unsubscribe(s, (c + 1) % CHANNELS));
    }
    outcome
  };
  for kind in [Kind::Lookup, Kind::Scanning, Kind::Managed] {
    let difference =
      check_sequence(kind, SEEDS[0], &mut remove_other_channels).expect_err("the over-removal must fail");
    let Command::Unsubscribe(s, c) = difference.command else {
      panic!("expected a wrong unsubscribe, got {difference:?}");
    };
    assert_eq!(difference.check, Command::Publish((c + 1) % CHANNELS));
    assert!(difference.expected.deliveries.contains(&s));
    assert!(!difference.actual.deliveries.contains(&s));
  }
}

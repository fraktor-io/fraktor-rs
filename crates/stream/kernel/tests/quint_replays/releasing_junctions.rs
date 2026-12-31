// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Stages with several neighbours that hold a value of the user (`releasing_stages.rs`).

use std::sync::Mutex;

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  error::StreamError,
  graph_ops::junction::{Partition, WireTap},
  operators::{switch_map::SwitchStage, MapStage},
  supervision::SupervisionDecider,
};

use super::{
  brittle_value::{Brittle, Value, PLAIN},
  port_user::{Act, PortUser},
  releasing_stages::Moves,
  single_value_stages::{failure, Stream},
};

/// A partition whose first outlet is asked. `route` chooses the outlet.
fn run_partition(
  stream: &mut Stream,
  decider: SupervisionDecider,
  route: impl Fn(&Brittle) -> Result<i64, StreamError> + Send + Sync + 'static,
) {
  let stage = Partition::try_new(2, route).expect("two outlets");
  stream.run_fan_out(stage.with_supervision_decider(decider));
  stream.receive(0, Act::Ask);
}

fn give_the_first() -> Moves {
  Moves::new(|stream| stream.send(Act::Give(1)), |stream| stream.signal(0))
}

pub(crate) fn partition_refuses(stream: &mut Stream) -> Moves {
  run_partition(stream, SupervisionDecider::stopping(), |_| Err(failure()));
  give_the_first()
}

pub(crate) fn partition_skips(stream: &mut Stream) -> Moves {
  run_partition(stream, SupervisionDecider::resuming(), |_| Err(failure()));
  give_the_first()
}

pub(crate) fn partition_resumes(stream: &mut Stream) -> Moves {
  let journal = stream.journal.clone();
  run_partition(stream, SupervisionDecider::resuming(), move |_| Err(journal.error(Value::Second)));
  give_the_first()
}

pub(crate) fn partition_to_closed(stream: &mut Stream) -> Moves {
  run_partition(stream, SupervisionDecider::stopping(), |_| Ok(1));
  stream.receive(1, Act::CancelWithoutCause);
  give_the_first()
}

pub(crate) fn partition_pending_leaves(stream: &mut Stream) -> Moves {
  run_partition(stream, SupervisionDecider::stopping(), |_| Ok(1));
  stream.send(Act::Give(1));
  Moves::new(|stream| stream.receive(1, Act::CancelWithoutCause), |stream| stream.signal(0))
}

/// A wire tap whose second outlet has not asked for the copy of the first value.
pub(crate) fn run_wire_tap(stream: &mut Stream) {
  stream.run_fan_out(WireTap::new());
  stream.receive(0, Act::Ask);
  stream.send(Act::Give(1));
}

pub(crate) fn wire_tap_fails(stream: &mut Stream) -> Moves {
  run_wire_tap(stream);
  Moves::new(|stream| stream.send(Act::Fail(failure())), |stream| stream.signal(0))
}

pub(crate) fn wire_tap_loses_its_tap(stream: &mut Stream) -> Moves {
  run_wire_tap(stream);
  Moves::new(
    |stream| {
      stream.receive(1, Act::CancelWithoutCause);
      stream.receive(0, Act::Ask);
    },
    |stream| stream.signal(0),
  )
}

/// The main stream brings `next` while `act` of the first inner source is on its way.
fn switch_with(stream: &mut Stream, act: Act, next: Source<Brittle>) -> Moves {
  let before = PortUser::default();
  let inner = Mutex::new(vec![next, stream.source_of(&before)]);
  let create = move |_: Brittle| inner.lock().expect("sources").pop().ok_or_else(failure);
  let flow = Flow::from_function(|element| element).via_stage(MapStage::try_new(create));
  stream.run_through(flow.via_stage(SwitchStage::new()));
  stream.receive(0, Act::Ask);
  stream.send(Act::Give(PLAIN));
  Moves::new(
    move |stream| {
      let main = stream.sender.clone();
      let moves_on = Act::Call(Box::new(move || main.act(Act::Give(PLAIN))));
      before.act(Act::All(vec![act, moves_on]));
      stream.system.rest();
    },
    |stream| stream.signal(0),
  )
}

pub(crate) fn switch_gets_a_late_element(stream: &mut Stream) -> Moves {
  switch_with(stream, Act::Give(1), Source::never())
}

pub(crate) fn switch_gets_a_late_last_element(stream: &mut Stream) -> Moves {
  switch_with(stream, Act::GiveTheLast(1), Source::never())
}

/// No other source takes the place of the first one.
pub(crate) fn switch_to_nothing_gets_a_late_element(stream: &mut Stream) -> Moves {
  switch_with(stream, Act::Give(1), Source::empty())
}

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

//! The operators that hold answers which are still to come, or which wait for a demand.

use std::{
  future::{self, Future},
  marker::PhantomData,
  pin::Pin,
};

use fraktor_stream_kernel::kernel::{
  async_map::{
    map_async::MapAsyncStage,
    map_async_partitioned::{MapAsyncPartitionedStage, PartitionOrder},
    map_async_unordered::MapAsyncUnorderedStage,
  },
  dsl::Flow,
  error::StreamError,
  traversal::NotUsed,
};
#[cfg(feature = "blocking-api")]
use {
  super::resting_system::RestingSystem,
  fraktor_actor_kernel::kernel::{
    actor::{supervision::ActorError, Actor, ActorContext, Props},
    message::Message,
    timing::timeout::Timeout,
  },
  fraktor_stream_kernel::kernel::actor_interop::AskStage,
  std::time::Duration,
};

use super::{
  buffer_owner::{counted, Owner, Typed},
  marked_value::{Marked, Seats},
};

/// The number of an answer that never comes.
pub(crate) const NEVER: u32 = 4;

/// Behind the numbers of the three values. Such a key has no value.
const PLAIN: u32 = 3;

type Answer = Pin<Box<dyn Future<Output = Result<Marked, StreamError>> + Send>>;

/// An answer that is there at once, but for one number.
fn ready(seats: &Seats, number: u32) -> Answer {
  if number == NEVER {
    Box::pin(future::pending())
  } else {
    Box::pin(future::ready(Ok(seats.take(number))))
  }
}

/// An answer that never comes and holds a value.
fn running(value: Marked) -> Answer {
  Box::pin(async move {
    future::pending::<()>().await;
    Ok(value)
  })
}

/// `mapAsync`, `mapAsyncUnordered` or `mapAsyncPartitioned`.
pub(crate) fn map_async(owner: Owner, seats: Seats) -> Flow<u32, u32, NotUsed> {
  let numbers = Flow::from_function(|number: u32| number);
  match owner {
    | Owner::MapAsync => {
      let stage = MapAsyncStage::new(4, move |number| Ok(ready(&seats, number)));
      numbers.via_stage(stage.expect("a parallelism")).via(counted())
    },
    | Owner::MapAsyncUnordered => {
      let stage = MapAsyncUnorderedStage::new(4, move |number| Ok(ready(&seats, number)));
      numbers.via_stage(stage.expect("a parallelism")).via(counted())
    },
    | Owner::MapAsyncUnorderedRunning => {
      let stage = MapAsyncUnorderedStage::new(4, move |number| Ok(running(seats.take(number))));
      numbers.via_stage(stage.expect("a parallelism")).via(counted())
    },
    | Owner::MapAsyncPartitioned => {
      let map = move |number, _| {
        let answer = ready(&seats, number);
        Ok(async move { answer.await.map(Some) })
      };
      let stage = MapAsyncPartitionedStage::new(4, PartitionOrder::Ordered, |number: &u32| Ok(*number), map);
      let stage = Typed(stage.expect("a parallelism"), PhantomData::<fn(u32) -> Marked>);
      numbers.via_stage(stage).via(counted())
    },
    | Owner::MapAsyncPartitionedRunning => {
      // The first slot has a key and an answer with a value each.
      let keys = seats.clone();
      let partition = move |number: &u32| Ok(keys.first_key(*number, if *number == 0 { 0 } else { PLAIN }));
      let map = move |number, _| {
        let answer = running(seats.take(number + 1));
        Ok(async move { answer.await.map(Some) })
      };
      let stage = MapAsyncPartitionedStage::new(4, PartitionOrder::Ordered, partition, map);
      let stage = Typed(stage.expect("a parallelism"), PhantomData::<fn(u32) -> Marked>);
      numbers.via_stage(stage).via(counted())
    },
    | other => panic!("{other:?} is no asynchronous map of this build"),
  }
}

/// Replies to each number but one with the value of that number.
#[cfg(feature = "blocking-api")]
struct Answering(Seats);

#[cfg(feature = "blocking-api")]
impl Actor for Answering {
  fn receive(&mut self, cx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&number) = message.downcast_ref::<u32>().filter(|number| **number != NEVER) {
      cx.sender().tell(Message::new(self.0.take(number)), cx.self_ref());
    }
    Ok(())
  }
}

/// `ask`. The clock of `system` stands still, so that no reply comes too late.
#[cfg(feature = "blocking-api")]
pub(crate) fn ask(system: &mut RestingSystem, seats: Seats) -> Flow<u32, u32, NotUsed> {
  let actor = system.actor_of(Props::new(move || Answering(seats.clone())));
  let stage = AskStage::<u32, Marked>::new(4, actor, Timeout::new(Duration::from_secs(1)));
  Flow::from_function(|number: u32| number).via_stage(stage.expect("a parallelism")).via(counted())
}

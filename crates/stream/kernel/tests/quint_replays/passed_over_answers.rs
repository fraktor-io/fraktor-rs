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

//! The stages that pass over a future, its answer or its key.

use std::{
  future::Future,
  marker::PhantomData,
  mem,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel::kernel::{
  async_map::{
    map_async::MapAsyncStage,
    map_async_partitioned::{MapAsyncPartitionedStage, PartitionOrder},
    map_async_unordered::MapAsyncUnorderedStage,
  },
  attributes::Attributes,
  dsl::Flow,
  error::StreamError,
  operators::{
    lazy_future_unfold::FutureSource,
    recover::{RecoverSource, RecoverWithStage},
  },
  traversal::NotUsed,
};
#[cfg(feature = "blocking-api")]
use {
  fraktor_actor_kernel::kernel::{
    actor::{supervision::ActorError, Actor, ActorContext, Props, Status},
    message::Message,
    timing::timeout::Timeout,
  },
  fraktor_stream_kernel::kernel::actor_interop::AskStage,
  std::time::Duration,
};

use super::{
  buffer_owner::{source_of, Line, Typed},
  marked_value::{Journal, Marked, Seats},
  passed_over_site::{error, resuming, Deciding, End, Heard, Signal, Site, PLAIN},
  port_user::Act,
};

/// Holds an answer back until it opens.
#[derive(Clone, Default)]
struct Gate(Arc<Mutex<(bool, Option<Waker>)>>);

impl Gate {
  fn open(&self) {
    let waker = {
      let mut gate = self.0.lock().expect("a gate");
      gate.0 = true;
      gate.1.take()
    };
    waker.expect("the stage waits for the answer").wake();
  }
}

/// A future with a value of the user in it.
struct Answer<T> {
  answer: Option<Result<T, StreamError>>,
  gate: Option<Gate>,
  _held: Marked,
}

impl<T: Unpin> Future for Answer<T> {
  type Output = Result<T, StreamError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if let Some(gate) = &self.gate {
      let mut gate = gate.0.lock().expect("a gate");
      if !gate.0 {
        gate.1 = Some(cx.waker().clone());
        return Poll::Pending;
      }
    }
    Poll::Ready(self.answer.take().expect("one answer"))
  }
}

/// What the function of the user does.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Plan {
  Answers,
  Fails,
  Refuses,
}

pub(crate) fn reach(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  let later = matches!(
    site,
    Site::MapAsyncAnswersLater
      | Site::MapAsyncSkipsLater
      | Site::UnorderedAnswersLater
      | Site::UnorderedSkipsLater
      | Site::PartitionedAnswersLater
  );
  let plan = match site {
    | Site::MapAsyncAnswers
    | Site::MapAsyncAnswersLater
    | Site::UnorderedAnswers
    | Site::UnorderedAnswersLater
    | Site::PartitionedAnswers
    | Site::PartitionedAnswersLater => Plan::Answers,
    | Site::MapAsyncSkips
    | Site::MapAsyncSkipsLater
    | Site::UnorderedSkips
    | Site::UnorderedSkipsLater
    | Site::PartitionedSkips => Plan::Fails,
    | Site::MapAsyncRefuses | Site::UnorderedRefuses | Site::PartitionedRefuses | Site::PartitionedFails => {
      Plan::Refuses
    },
    | Site::MapAsyncSkipsBehind => return Some(skips_behind(seats, journal)),
    | Site::FutureAnswers | Site::FutureMayAnswer => return Some(source(site, seats, journal)),
    | Site::RecoverAnswers | Site::RecoverAnswersLater => return Some(recovers(site, seats, journal)),
    #[cfg(feature = "blocking-api")]
    | Site::AskMismatch | Site::AskSkips => return Some(ask(site, deciding, seats, journal)),
    | _ => return None,
  };
  let gate = Gate::default();
  // The numbers of the values: the future, its key if it has one, and the error behind them.
  let (held, at) = (seats.clone(), later.then(|| gate.clone()));
  let answer = move |behind: u32| match plan {
    | Plan::Refuses => Err(error(&held, 0)),
    | _ => {
      let answer = if plan == Plan::Fails { Err(error(&held, behind)) } else { Ok(0) };
      Ok(Answer { answer: Some(answer), gate: at.clone(), _held: held.take(0) })
    },
  };
  let flow = match site {
    | Site::MapAsyncAnswers
    | Site::MapAsyncAnswersLater
    | Site::MapAsyncSkips
    | Site::MapAsyncSkipsLater
    | Site::MapAsyncRefuses => {
      Flow::from_function(|number: u32| number).via_stage(MapAsyncStage::new(1, move |_| answer(1)).expect("a size"))
    },
    | Site::PartitionedAnswers
    | Site::PartitionedAnswersLater
    | Site::PartitionedSkips
    | Site::PartitionedRefuses
    | Site::PartitionedFails => partitioned(site, seats, answer),
    | _ => Flow::from_function(|number: u32| number)
      .via_stage(MapAsyncUnorderedStage::new(1, move |_| answer(1)).expect("a size")),
  };
  let attributes = if site == Site::PartitionedFails { Attributes::none() } else { deciding.resuming() };
  let mut line = Line::asking(journal, flow, attributes);
  Some(Box::new(move || {
    let got = line.receiver.sight().got;
    line.send(PLAIN);
    if later {
      gate.open();
      line.system.rest();
    }
    line.heard(got)
  }))
}

/// The answer comes before the receiver asks for it.
fn source(site: Site, seats: &Seats, journal: &Journal) -> End {
  let (gate, held) = (Gate::default(), seats.clone());
  let at = gate.clone();
  let source = if site == Site::FutureAnswers {
    FutureSource::new(move || Answer {
      answer: Some(Ok(Marked::default())),
      gate: Some(at.clone()),
      _held: held.take(0),
    })
  } else {
    FutureSource::new_optional(move || Answer {
      answer: Some(Ok(Some(Marked::default()))),
      gate: Some(at.clone()),
      _held: held.take(0),
    })
  };
  let (mut line, _) = Line::from(journal, source_of(source));
  Box::new(move || {
    gate.open();
    line.system.rest();
    line.ask();
    one_element(&line)
  })
}

/// The end of the stream follows the element at once.
fn one_element(line: &Line) -> Heard {
  let heard = line.heard(0);
  match heard.signal {
    | Signal::Completion if line.receiver.sight().got == 1 => Heard { signal: Signal::Element, ..heard },
    | _ => heard,
  }
}

fn recovers(site: Site, seats: &Seats, journal: &Journal) -> End {
  let (gate, held) = (Gate::default(), seats.clone());
  let at = (site == Site::RecoverAnswersLater).then(|| gate.clone());
  let later = at.is_some();
  let stage = RecoverWithStage::with_retries(1, move |_| {
    let (held, at) = (held.clone(), at.clone());
    Some(RecoverSource::future(move || Answer { answer: Some(Ok(0_u32)), gate: at.clone(), _held: held.take(0) }))
  });
  let flow = Flow::from_function(|number: u32| number).via_stage(Typed(stage, PhantomData::<fn(u32) -> u32>));
  let mut line = Line::asking(journal, flow, Attributes::none());
  Box::new(move || {
    line.sender.act(Act::Fail(StreamError::from_message("the stream fails")));
    line.system.rest();
    if later {
      gate.open();
      line.system.rest();
    }
    one_element(&line)
  })
}

fn partitioned(
  site: Site,
  seats: &Seats,
  answer: impl Fn(u32) -> Result<Answer<u32>, StreamError> + Send + Sync + 'static,
) -> Flow<u32, u32, NotUsed> {
  let (elements, keys) = (seats.clone(), seats.clone());
  let refuses = matches!(site, Site::PartitionedRefuses | Site::PartitionedFails);
  let partition = move |_: &Marked| match site {
    | Site::PartitionedRefuses => Err(error(&keys, 1)),
    | Site::PartitionedFails => Err(StreamError::from_message("no partition")),
    | _ => Ok(keys.first_key(0, 1)),
  };
  let map = move |_, _| {
    let Answer { answer, gate, _held } = answer(2)?;
    Ok(Answer { answer: answer.map(|answer| answer.map(Some)), gate, _held })
  };
  let stage = MapAsyncPartitionedStage::new(1, PartitionOrder::Ordered, partition, map).expect("a size");
  Flow::from_function(move |_: u32| if refuses { elements.take(0) } else { Marked::default() })
    .via_stage(Typed(stage, PhantomData::<fn(Marked) -> u32>))
}

/// The second future fails while the first one still runs, and a third one is ready behind them.
fn skips_behind(seats: &Seats, journal: &Journal) -> End {
  let (gate, first, held) = (Gate::default(), Mutex::new(true), seats.clone());
  let at = gate.clone();
  let stage = MapAsyncStage::new(3, move |number: u32| {
    let first = mem::replace(&mut *first.lock().expect("a flag"), false);
    let answer = if number == 0 { Err(error(&held, 0)) } else { Ok(0) };
    Ok(Answer { answer: Some(answer), gate: first.then(|| at.clone()), _held: Marked::default() })
  });
  let flow = Flow::from_function(|number: u32| number).via_stage(stage.expect("a size"));
  let mut line = Line::asking(journal, flow, resuming());
  for number in [PLAIN, 0, PLAIN] {
    line.send(number);
  }
  gate.open();
  line.system.rest();
  Box::new(move || line.hear_after_asking())
}

/// Replies with the first value, or with a failure that has it.
#[cfg(feature = "blocking-api")]
struct Replying(Seats, bool);

#[cfg(feature = "blocking-api")]
impl Actor for Replying {
  fn receive(&mut self, cx: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    if self.1 {
      cx.sender().tell(Status::failure(self.0.failure(0)), cx.self_ref());
    } else {
      cx.sender().tell(Message::new(self.0.take(0)), cx.self_ref());
    }
    Ok(())
  }
}

#[cfg(feature = "blocking-api")]
fn ask(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> End {
  let (fails, seats) = (site == Site::AskSkips, seats.clone());
  let mut line = Line::new(journal);
  let actor = line.system.actor_of(Props::new(move || Replying(seats.clone(), fails)));
  let stage = AskStage::<u32, u32>::new(1, actor, Timeout::new(Duration::from_secs(1))).expect("a size");
  let attributes = if fails { deciding.resuming() } else { Attributes::none() };
  line.run(line.source().via(Flow::from_function(|number: u32| number).via_stage(stage)), attributes);
  line.ask();
  Box::new(move || line.hear_behind(PLAIN))
}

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

//! The operators that pass an element, an error, or a state of the user over.

use std::{
  iter,
  marker::PhantomData,
  mem,
  num::NonZeroUsize,
  panic::panic_any,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  async_time::FlowWithContext,
  attributes::Attributes,
  dsl::{Flow, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  operators::{
    expand::ExpandStage,
    flatten::{FlattenStage, MapConcatStage},
    lazy_future_unfold::AggregateWithBoundaryStage,
    recover::{RecoverSource, RecoverWithStage},
    sink::ForeachSink,
    stateful_map_concat::{StatefulMapConcatAccumulator, StatefulMapConcatElements, StatefulMapConcatStage},
    windowing::GroupedAdjacentByWeightedStage,
    BatchStage, MapStage, SinkStage,
  },
  stage::{CreateContext, StageLogic},
  substream::{source::SubSource, SplitStage},
  traversal::{Keep, NotUsed},
};

use super::{
  buffer_owner::{counted, sink_of, source_of, Line, SourceGraph, Typed},
  marked_value::{Journal, Marked, MarkedFailure, Seats},
  passed_over_site::{error, Deciding, End, Holding, Site, PLAIN},
  port_user::Act,
};

pub(crate) type Pair = (u32, Marked);

pub(crate) fn reach(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  batch(site, deciding, seats, journal)
    .or_else(|| expand(site, deciding, seats, journal))
    .or_else(|| adjacent(site, deciding, seats, journal))
    .or_else(|| concat(site, deciding, seats, journal))
    .or_else(|| sink(site, deciding, seats, journal))
    .or_else(|| source(site, deciding, seats, journal))
    .or_else(|| context(site, deciding, seats, journal))
    .or_else(|| split(site, deciding, seats, journal))
}

/// Each number with its value.
pub(crate) fn pairs(seats: &Seats) -> Flow<u32, Pair, NotUsed> {
  let seats = seats.clone();
  Flow::from_function(move |number| (number, seats.take(number)))
}

pub(crate) fn numbers() -> Flow<u32, u32, NotUsed> {
  Flow::from_function(|number| number)
}

fn batch(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  let (at_cost, at_seed) = (seats.clone(), seats.clone());
  let asked = AtomicBool::new(false);
  let cost = move |(number, _): &Pair| match (*number, site) {
    | (0, Site::BatchSkips | Site::BatchRestarts) => Err(at_cost.failure(1)),
    // It is asked for the second time when the element that waited gets its turn.
    | (0, Site::BatchSkipsPending) if asked.swap(true, Ordering::SeqCst) => Err(at_cost.failure(1)),
    | _ => Ok(1),
  };
  let seed = move |pair: Pair| match (pair.0, site) {
    | (1, Site::BatchSkipsLast) => Err(at_seed.failure(0)),
    | _ => Ok(pair),
  };
  let (size, attributes) = match site {
    | Site::BatchSkips => (9, deciding.resuming()),
    | Site::BatchRestarts => (9, deciding.restarting()),
    | Site::BatchSkipsPending | Site::BatchSkipsLast => (1, deciding.resuming()),
    | _ => return None,
  };
  let stage = Typed(BatchStage::try_weighted(size, cost, seed, |_, _| Ok(())), PhantomData::<fn(Pair) -> Pair>);
  let mut line = Line::new(journal);
  let elements = if site == Site::BatchSkipsLast { Seats::none() } else { seats.clone() };
  line.run(line.source().via(pairs(&elements).via_stage(stage).via(counted())), attributes);
  Some(match site {
    | Site::BatchSkips => Box::new(move || line.hear_behind(0)),
    | Site::BatchRestarts => {
      line.send(2);
      Box::new(move || line.hear_behind(0))
    },
    | Site::BatchSkipsPending => {
      line.send(PLAIN);
      line.send(0);
      Box::new(move || line.hear_after_asking())
    },
    | _ => {
      line.send(PLAIN);
      line.send(1);
      line.sender.act(Act::Complete);
      line.system.rest();
      Box::new(move || line.hear_after_asking())
    },
  })
}

fn expand(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  let held = seats.clone();
  let flow = match site {
    | Site::ExpandSkips | Site::ExpandIteratorFails | Site::ExpandReplaces | Site::ExpandEnds => {
      let expander = move |number: u32| {
        let _held = held.take(if site == Site::ExpandIteratorFails { 1 } else { number });
        let items: Box<dyn Iterator<Item = Result<u32, MarkedFailure>> + Send> = match site {
          | Site::ExpandSkips => return Err(held.failure(0)),
          | Site::ExpandIteratorFails => Box::new(iter::once(Err(held.failure(0)))),
          | Site::ExpandEnds => Box::new(iter::empty()),
          | _ => Box::new(iter::repeat_with(|| Ok(0))),
        };
        Ok(Holding { items, _held })
      };
      numbers().via_stage(Typed(ExpandStage::try_new(expander), PhantomData::<fn(u32) -> u32>))
    },
    | Site::ExtrapolateSeed | Site::ExtrapolateReplaces => {
      let elements = Flow::from_function(move |number: u32| Arc::new(held.take(number)));
      let stage = ExpandStage::extrapolate(|_: &Arc<Marked>| iter::repeat_with(Arc::default), None);
      elements.via_stage(Typed(stage, PhantomData::<fn(Arc<Marked>) -> Arc<Marked>>)).via(counted())
    },
    | Site::ExtrapolateEnds => {
      let ends = move |_: &u32| Holding { items: iter::empty(), _held: held.take(0) };
      numbers().via_stage(Typed(ExpandStage::extrapolate(ends, None), PhantomData::<fn(u32) -> u32>))
    },
    | _ => return None,
  };
  let ends = matches!(site, Site::ExpandEnds | Site::ExtrapolateEnds);
  let mut line = Line::asking(journal, flow, if ends { Attributes::none() } else { deciding.resuming() });
  Some(match site {
    | Site::ExpandSkips | Site::ExpandIteratorFails => Box::new(move || line.hear_behind(PLAIN)),
    | Site::ExpandEnds => Box::new(move || line.hear_behind(0)),
    | Site::ExtrapolateEnds => {
      line.send(PLAIN);
      Box::new(move || {
        line.ask();
        line.hear_behind(PLAIN)
      })
    },
    | Site::ExtrapolateSeed => {
      line.send(0);
      Box::new(move || line.hear_after_asking())
    },
    | _ => {
      line.send(0);
      Box::new(move || {
        line.send(PLAIN);
        line.hear_after_asking()
      })
    },
  })
}

fn adjacent(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  let (at_key, at_cost) = (seats.clone(), seats.clone());
  let marks_key = matches!(site, Site::AdjacentKey | Site::AdjacentHeavy);
  let key = move |(number, _): &Pair| {
    if site == Site::AdjacentSkips {
      panic_any(error(&at_key, 1));
    }
    at_key.first_key(0, if marks_key { *number } else { PLAIN })
  };
  let cost = move |(number, _): &Pair| match (site, *number) {
    | (Site::AdjacentRestarts, 0) => panic_any(error(&at_cost, 1)),
    | (Site::AdjacentHeavy, _) => 9,
    | _ => 1,
  };
  let attributes = match site {
    | Site::AdjacentRestarts => deciding.restarting(),
    | Site::AdjacentSkips | Site::AdjacentKey | Site::AdjacentHeavy => deciding.resuming(),
    | _ => return None,
  };
  let elements = if marks_key { Seats::none() } else { seats.clone() };
  let stage = GroupedAdjacentByWeightedStage::new(key, 9, cost);
  let stage = Typed(stage, PhantomData::<fn(Pair) -> Vec<Pair>>);
  let mut line = Line::asking(journal, pairs(&elements).via_stage(stage).via(counted()), attributes);
  match site {
    | Site::AdjacentRestarts => line.send(2),
    | Site::AdjacentKey => {
      line.send(0);
      return Some(Box::new(move || line.hear_behind(PLAIN)));
    },
    | _ => {},
  }
  Some(Box::new(move || line.hear_behind(0)))
}

/// Its elements come from an iterator with the third value, and it has the second one.
struct Accumulating {
  seats: Seats,
  fails: bool,
  ends: bool,
  _held: Marked,
}

impl StatefulMapConcatAccumulator<u32, u32> for Accumulating {
  fn apply(&mut self, number: u32) -> Result<StatefulMapConcatElements<u32>, StreamError> {
    if self.fails {
      let elements = [Ok(0), Err(error(&self.seats, 0))].into_iter();
      return Ok(Box::new(Holding { items: elements, _held: self.seats.take(2) }));
    }
    let _held = self.seats.take(number);
    if self.ends {
      // It says nothing about its end before it gets there.
      return Ok(Box::new(Holding { items: iter::from_fn(|| None), _held }));
    }
    Ok(Box::new(Holding { items: iter::once(Ok(0)), _held }))
  }
}

fn concat(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  let held = seats.clone();
  let flow = match site {
    | Site::StatefulRestarts | Site::StatefulReplaces | Site::StatefulEnds => {
      let fails = site == Site::StatefulRestarts;
      numbers().via_stage(StatefulMapConcatStage::with_accumulator(move || Accumulating {
        seats: held.clone(),
        fails,
        ends: site == Site::StatefulEnds,
        _held: if fails { held.take(1) } else { Marked::default() },
      }))
    },
    | Site::ConcatSkips => {
      let fails = move |_: u32| Err::<iter::Empty<Result<u32, MarkedFailure>>, _>(held.failure(0));
      numbers().via_stage(MapConcatStage::try_new(fails))
    },
    | Site::ConcatExhausted => {
      numbers().map_concat(move |number| Holding { items: iter::empty::<u32>(), _held: held.take(number) })
    },
    | Site::AggregateSkips | Site::AggregateSkipsLast => {
      let (at_end, fails) = (seats.clone(), site == Site::AggregateSkips);
      let aggregate = move |_, _: u32| if fails { Err(error(&held, 0)) } else { Ok(((), false)) };
      let harvest = move |()| Err::<u32, _>(error(&at_end, 0));
      let stage = AggregateWithBoundaryStage::new(|| Ok(()), aggregate, harvest);
      numbers().via_stage(Typed(stage, PhantomData::<fn(u32) -> u32>))
    },
    | _ => return None,
  };
  let attributes = match site {
    | Site::StatefulRestarts => deciding.restarting(),
    | Site::StatefulEnds => Attributes::none(),
    | _ => deciding.resuming(),
  };
  let mut line = Line::asking(journal, flow, attributes);
  Some(match site {
    | Site::StatefulRestarts => {
      line.send(PLAIN);
      Box::new(move || line.hear_after_asking())
    },
    | Site::StatefulReplaces => {
      line.send(0);
      line.ask();
      Box::new(move || line.hear_behind(PLAIN))
    },
    | Site::AggregateSkipsLast => {
      line.send(PLAIN);
      Box::new(move || {
        line.sender.act(Act::Complete);
        line.system.rest();
        line.heard(0)
      })
    },
    | _ => Box::new(move || line.hear_behind(0)),
  })
}

/// A sink that cannot be materialized.
struct Missing(Seats);

impl SinkStage for Missing {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    _: usize,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    Err(error(&self.0, 0))
  }
}

fn sink(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  let held = seats.clone();
  let mut line = Line::new(journal);
  let deciding = if site == Site::ForeachStops { Deciding::Fails } else { deciding };
  let attributes = deciding.resuming();
  match site {
    | Site::ForeachSkips | Site::ForeachStops => {
      let sink = sink_of(ForeachSink::new(move |_: Marked| panic_any(error(&held, 0))));
      let sink = Seats::none().flow().to_mat(sink, Keep::left).with_attributes(attributes);
      line.source().to(sink).run(&line.system.materializer).expect("a running stream");
      line.system.rest();
    },
    | Site::SubstreamSkips => {
      let substreams = Seats::none().flow().group_by(3, |_| 0, false);
      let sink = substreams.to(sink_of(Missing(held))).with_attributes(attributes);
      line.source().to(sink).run(&line.system.materializer).expect("a running stream");
      line.system.rest();
    },
    | Site::TapDetached => {
      let function = seats.take(1);
      let tap = move |_: u32| {
        let _function = &function;
        panic_any(error(&held, 0));
      };
      line = Line::asking(journal, numbers().wire_tap_foreach(tap), Attributes::none());
    },
    | _ => return None,
  }
  Some(Box::new(move || line.hear_behind(PLAIN)))
}

/// A function that fails for the number 0 with the first value: it `throws` the error, or returns it.
fn failing(seats: &Seats, throws: bool) -> impl Fn(u32) -> Result<u32, MarkedFailure> + Send + Sync + 'static {
  let held = seats.clone();
  move |number| match number {
    | 0 if throws => panic_any(error(&held, 0)),
    | 0 => Err(held.failure(0)),
    | _ => Ok(number),
  }
}

/// The elements with which a `wireTap` calls its [`failing`] function. The stream goes on behind the failure.
pub(crate) fn calls_of_a_tap(seats: &Seats, journal: &Journal, attributes: Attributes, throws: bool) -> Vec<u32> {
  let calls = Arc::new(Mutex::new(Vec::new()));
  let (fails, called) = (failing(seats, throws), calls.clone());
  let tap = move |number: u32| {
    called.lock().expect("calls").push(number);
    fails(number).map(drop)
  };
  let flow = if throws {
    numbers().wire_tap_foreach(move |number| tap(number).expect("it throws its error"))
  } else {
    numbers().try_wire_tap_foreach(tap)
  };
  let mut line = Line::asking(journal, flow, attributes);
  line.send(0);
  line.ask();
  line.send(PLAIN);
  assert_eq!(line.receiver.sight().got, 2, "the stream goes on");
  let calls = calls.lock().expect("calls");
  calls.clone()
}

/// The failure that the receiver hears behind a `map` with a [`failing`] function.
pub(crate) fn failure_of_a_map(
  seats: &Seats,
  journal: &Journal,
  attributes: Attributes,
  throws: bool,
) -> Option<String> {
  let fails = failing(seats, throws);
  let stage = if throws {
    MapStage::new(move |number| fails(number).expect("it throws its error"))
  } else {
    MapStage::try_new(fails)
  };
  let mut line = Line::asking(journal, numbers().via_stage(stage), attributes);
  line.send(0);
  let sight = line.receiver.sight();
  sight.failure.as_ref().map(ToString::to_string)
}

/// An element whose first clone fails, if it has seats.
struct Fickle(Option<(Seats, AtomicBool)>);

impl Clone for Fickle {
  fn clone(&self) -> Self {
    if let Some((seats, cloned)) = &self.0 {
      if !cloned.swap(true, Ordering::SeqCst) {
        panic_any(error(seats, 0));
      }
    }
    Self(None)
  }
}

fn source(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  let restarts = matches!(site, Site::IterableRestarts | Site::IteratorRestarts | Site::IteratorCreatedAgain);
  let attributes = if restarts { deciding.restarting() } else { deciding.resuming() };
  let (held, created) = (seats.clone(), AtomicBool::new(false));
  match site {
    | Site::IterableSkips | Site::IterableRestarts => {
      let elements = vec![Fickle(Some((held, AtomicBool::new(false)))), Fickle(None), Fickle(None)];
      let empty = Flow::from_function(|_: u32| Fickle(None));
      let flow = empty.concat_all_lazy([Source::from_vec(elements)]).via(counted());
      let mut line = Line::new(journal);
      line.run(line.source().via(flow), attributes);
      line.sender.act(Act::Complete);
      line.system.rest();
      Some(Box::new(move || line.hear_after_asking()))
    },
    | Site::IteratorSkips | Site::IteratorRestarts | Site::IteratorCreatedAgain => {
      let source = RecoverSource::from_graph(move || {
        let first = !created.swap(true, Ordering::SeqCst);
        if first && site == Site::IteratorCreatedAgain {
          panic_any(error(&held, 0));
        }
        let (mut fails, seats) = (first, held.clone());
        let items = iter::repeat_with(move || {
          if mem::replace(&mut fails, false) {
            panic_any(error(&seats, 0));
          }
          Ok(Marked::default())
        });
        Holding { items, _held: if site == Site::IteratorRestarts { held.take(1) } else { Marked::default() } }
      });
      let mut line = Line::new(journal);
      line.run(source_of(source).via(counted()), attributes);
      Some(Box::new(move || line.hear_after_asking()))
    },
    | Site::RecoverSwitches => {
      let source = seats.take(1);
      let source = Mutex::new(Some(source));
      let stage = RecoverWithStage::new(move |_| {
        let held = source.lock().expect("a source").take();
        Some(RecoverSource::from_iterator(move || {
          let _held = &held;
          iter::repeat(0_u32)
        }))
      });
      let stage = Typed(stage, PhantomData::<fn(u32) -> u32>);
      let mut line = Line::asking(journal, numbers().via_stage(stage), Attributes::none());
      Some(Box::new(move || {
        line.sender.act(Act::Fail(error(&held, 0)));
        line.system.rest();
        line.heard(0)
      }))
    },
    | Site::RecoverEnds => {
      let stage = RecoverWithStage::new(move |_| {
        let held = held.clone();
        Some(RecoverSource::<u32>::from_graph(move || Holding { items: iter::empty(), _held: held.take(0) }))
      });
      let stage = Typed(stage, PhantomData::<fn(u32) -> u32>);
      let mut line = Line::asking(journal, numbers().via_stage(stage), Attributes::none());
      Some(Box::new(move || {
        line.sender.act(Act::Fail(StreamError::from_message("the stream fails")));
        line.system.rest();
        line.heard(0)
      }))
    },
    | _ => None,
  }
}

fn context(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  type Contextual<T> = FlowWithContext<(T, Marked), T, Marked, NotUsed>;
  let held = seats.clone();
  if site == Site::ContextRepeats {
    let elements = Flow::from_function(move |number: u32| match number {
      | 0 => (Arc::new(held.take(0)), Marked::default()),
      | _ => (Arc::default(), held.take(1)),
    });
    let flow: Contextual<Arc<Marked>> = FlowWithContext::identity();
    let mut line = Line::asking(
      journal,
      elements.via(flow.drop_repeated_with(|_, _| true).as_flow()).via(counted()),
      Attributes::none(),
    );
    line.send(0);
    line.ask();
    return Some(Box::new(move || line.hear_behind(1)));
  }
  let flow: Contextual<Marked> = FlowWithContext::identity();
  let at_filter = seats.clone();
  let flow = match site {
    | Site::ContextSkips => flow.filter(move |_| panic_any(error(&at_filter, 0))),
    | Site::ContextFilters => flow.filter(|_| false),
    | Site::ContextDrops => flow.drop(1),
    | Site::ContextDropsWhile => flow.drop_while(|_| true),
    | Site::ContextCollects => flow.collect(|_| None),
    | Site::ContextCollectsFirst => flow.collect_first(|_| None),
    | Site::ContextCollectsWhile => flow.collect_while(|_| None),
    | _ => return None,
  };
  let collects = matches!(site, Site::ContextCollects | Site::ContextCollectsFirst | Site::ContextCollectsWhile);
  let elements = Flow::from_function(move |_: u32| {
    if site == Site::ContextSkips {
      (Marked::default(), Marked::default())
    } else if collects {
      (Marked::default(), held.take(0))
    } else {
      (held.take(0), held.take(1))
    }
  });
  let attributes = if site == Site::ContextSkips { deciding.resuming() } else { Attributes::none() };
  let line = Line::asking(journal, elements.via(flow.as_flow()).via(counted()), attributes);
  Some(Box::new(move || line.hear_behind(PLAIN)))
}

fn split(site: Site, deciding: Deciding, seats: &Seats, journal: &Journal) -> Option<End> {
  let held = seats.clone();
  let fails = move |(number, _): &Pair| match (site, *number) {
    | (Site::SplitSkips, 0) => Err(error(&held, 1)),
    | (Site::SplitRefuses, 0) => Err(StreamError::from_message("no answer")),
    | (Site::SplitLeftAtEnd, 0) => Ok(true),
    | _ => Ok(false),
  };
  let stage = match site {
    | Site::SplitSkips | Site::SplitFails | Site::SplitLeft => SplitStage::when(fails),
    | Site::SplitRefuses | Site::SplitLeftAtEnd => SplitStage::after(fails),
    | _ => return None,
  };
  let leaves = matches!(site, Site::SplitLeft | Site::SplitLeftAtEnd);
  let substreams = pairs(seats).via_stage(stage);
  let flow = if site == Site::SplitFails {
    substreams.via(counted())
  } else {
    let read = move |substream: SubSource<Pair>| {
      let elements = Source::from_graph(GraphFragment::from_stage(SourceGraph(substream, PhantomData::<fn(Pair)>)));
      if leaves {
        elements.take(1)
      } else {
        elements
      }
    };
    let two = NonZeroUsize::new(2).expect("two");
    substreams.via(Flow::from_function(read)).via_stage(FlattenStage::merge(two)).via(counted())
  };
  let attributes = if site == Site::SplitRefuses { Attributes::none() } else { deciding.resuming() };
  let mut line = Line::asking(journal, flow, attributes);
  match site {
    | Site::SplitRefuses => {},
    | Site::SplitFails => {
      line.send(0);
      return Some(Box::new(move || {
        line.sender.act(Act::Fail(StreamError::from_message("the stream fails")));
        line.system.rest();
        line.heard(1)
      }));
    },
    | _ => {
      line.send(PLAIN);
      line.ask();
    },
  }
  Some(Box::new(move || line.hear_behind(0)))
}

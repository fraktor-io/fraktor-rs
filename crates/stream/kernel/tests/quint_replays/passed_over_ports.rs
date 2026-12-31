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

//! The queues, the callbacks and the ports that pass a value over.

use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc, Mutex,
};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::Source,
  error::StreamError,
  flow_control::{
    queue::{BoundedQueueStage, QueueSinkStage, QueueSourceStage},
    KillSwitch, KillSwitches,
  },
  operators::{FlowStage, OverflowStrategy, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::StageActorReceive,
  substream::source::{SubSourceOutlet, SubSourceOutletHandler},
  traversal::{Keep, NotUsed},
};

use super::{
  buffer_owner::{sink_of, source_of, Line},
  marked_value::{Journal, Marked, Seats},
  passed_over_site::{error, End, Heard, Signal, Site, PLAIN},
  port_user::Act,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

type Reaction = Arc<dyn Fn(&mut StageContext<'_>) -> Result<(), StreamError> + Send + Sync>;

/// A stage that asks for its first element, and from then on does what the test says. It outlives its ports.
#[derive(Clone)]
struct Reacting {
  on_push: Reaction,
  on_finish: Reaction,
  /// Completes the stage, whatever the event is.
  callback: Arc<Mutex<Option<AsyncCallback<Marked>>>>,
}

impl Reacting {
  fn new(on_push: impl Fn(&mut StageContext<'_>) -> Result<(), StreamError> + Send + Sync + 'static) -> Self {
    Self { on_push: Arc::new(on_push), on_finish: Arc::new(|_| Ok(())), callback: Arc::default() }
  }
}

impl InHandler for Reacting {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.on_push)(cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.on_finish)(cx)
  }
}

impl OutHandler for Reacting {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, _: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl TypedFlowStage for Reacting {
  type In = Marked;
  type Out = u32;
}

impl FlowStage for Reacting {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_in_handler(0, Box::new(self.clone()));
    logic.set_out_handler(0, Box::new(self.clone()));
    logic.set_pre_start(|cx| {
      cx.set_keep_going(true);
      cx.pull(IN).map_err(StreamError::from_protocol)
    });
    let stops = logic.async_callback(|cx, _: Marked| {
      cx.complete_stage();
      Ok(())
    });
    *self.callback.lock().expect("a callback") = Some(stops);
    Ok((logic, NotUsed))
  }
}

/// Leaves the demand of a substream alone.
struct Unread;

impl SubSourceOutletHandler<Marked> for Unread {
  fn on_pull(&mut self, _: &mut StageContext<'_>, _: &SubSourceOutlet<Marked>) -> Result<(), StreamError> {
    Ok(())
  }
}

fn pull(cx: &mut StageContext<'_>) -> Result<(), StreamError> {
  cx.pull(IN).map_err(StreamError::from_protocol)
}

pub(crate) fn reach(site: Site, seats: &Seats, journal: &Journal) -> Option<End> {
  let (seats, journal) = (seats.clone(), journal.clone());
  let end: End = match site {
    | Site::QueueFailsTwice => {
      let (line, queue) = Line::from(&journal, source_of(BoundedQueueStage::<Marked>::new(3)));
      queue.complete().expect("a running queue");
      Box::new(move || Heard::answered(&line.journal, || queue.fail(error(&seats, 0)).is_err()))
    },
    | Site::QueueSourceLeft => {
      let stage = QueueSourceStage::<Marked>::new(1, OverflowStrategy::Backpressure, 1);
      let (mut line, queue) = Line::from(&journal, source_of(stage));
      Box::new(move || {
        line.receiver.act(Act::Cancel(error(&seats, 0)));
        line.system.rest();
        let signal = match queue.watch_completion().value() {
          | Some(Ok(())) => Signal::Answer,
          | Some(Err(_)) => Signal::Panic,
          | None => Signal::Unheard,
        };
        Heard::new(signal, &journal)
      })
    },
    | Site::QueueSinkForgotten => {
      let sink = seats.flow().to_mat(sink_of(QueueSinkStage::<Marked>::new(1)), Keep::right);
      let (mut line, queue) = Line::into(&journal, sink);
      drop(queue.pull());
      line.system.rest();
      Box::new(move || line.hear_behind(0))
    },
    | Site::MaybeSucceedsTwice | Site::MaybeFailsTwice => {
      let (line, promise) = Line::from(&journal, Source::<Marked, _>::maybe());
      assert!(promise.try_success(None), "the first one completes it");
      Box::new(move || {
        Heard::answered(&line.journal, || match site {
          | Site::MaybeSucceedsTwice => !promise.try_success(Some(seats.take(0))),
          | _ => !promise.try_failure(error(&seats, 0)),
        })
      })
    },
    | Site::SwitchAbortsTwice => {
      let switch = KillSwitches::shared("passed over");
      switch.shutdown();
      Box::new(move || {
        Heard::answered(&journal, || {
          switch.abort(error(&seats, 0));
          true
        })
      })
    },
    | Site::CallbackGone | Site::FeedbackGone | Site::CallbackStopped => callback(site, seats, &journal),
    | Site::ActorBecomes => {
      let stage = Reacting::new(move |cx| {
        let old = seats.take(0);
        cx.get_stage_actor(StageActorReceive::new(move |_, _, _| {
          let _old = &old;
          Ok(())
        }))?;
        pull(cx)
      });
      let mut line = Line::asking(&journal, Seats::none().flow().via_stage(stage), Attributes::none());
      line.send(PLAIN);
      Box::new(move || line.hear_behind(PLAIN))
    },
    | Site::ActorBecomesInside => becomes_inside(seats, &journal),
    | _ => return port(site, seats, &journal),
  };
  Some(end)
}

/// The sender lives in the island of the stage and outlives it.
fn callback(site: Site, seats: Seats, journal: &Journal) -> End {
  let stage = Reacting::new(|_| Ok(()));
  let slot = stage.callback.clone();
  let mut line = Line::asking(journal, Seats::none().flow().via_stage(stage), Attributes::none());
  let callback = slot.lock().expect("a callback").take().expect("a running stage");
  if site == Site::CallbackStopped {
    line.sender.act(Act::KeepGoing(true));
    line.system.rest();
    return Box::new(move || {
      callback.invoke(Marked::default());
      callback.invoke(seats.take(0));
      line.system.rest();
      // The island answers the sender only if it has survived the event.
      let runs = Arc::new(AtomicBool::new(false));
      let ran = runs.clone();
      line.sender.act(Act::Call(Box::new(move || ran.store(true, Ordering::SeqCst))));
      line.system.rest();
      Heard::new(if runs.load(Ordering::SeqCst) { Signal::Answer } else { Signal::Panic }, &line.journal)
    });
  }
  callback.invoke(Marked::default());
  line.system.rest();
  Box::new(move || {
    Heard::answered(&line.journal, || {
      if site == Site::CallbackGone {
        callback.invoke(seats.take(0));
        return true;
      }
      callback.invoke_with_feedback(seats.take(0)).value().is_some_and(|feedback| feedback.is_err())
    })
  })
}

fn becomes_inside(seats: Seats, journal: &Journal) -> End {
  let reference: Arc<Mutex<Option<ActorRef>>> = Arc::default();
  let slot = reference.clone();
  let stage = Reacting::new(move |cx| {
    let old = seats.take(0);
    let actor = cx.get_stage_actor(StageActorReceive::new(move |cx, _, _| {
      let _old = &old;
      cx.get_stage_actor(StageActorReceive::new(|_, _, _| Ok(())))?;
      pull(cx)
    }))?;
    *slot.lock().expect("a reference") = Some(actor);
    Ok(())
  });
  let mut line = Line::asking(journal, Seats::none().flow().via_stage(stage), Attributes::none());
  line.send(PLAIN);
  Box::new(move || {
    let got = line.receiver.sight().got;
    let actor = reference.lock().expect("a reference").take().expect("a stage actor");
    actor.tell(Message::new(()), actor.no_sender());
    line.system.rest();
    line.heard(got)
  })
}

fn port(site: Site, seats: Seats, journal: &Journal) -> Option<End> {
  let mut stage = match site {
    | Site::UngrabbedPull => Reacting::new(pull),
    | Site::UngrabbedCancel => Reacting::new(|cx| {
      cx.cancel(IN, None);
      Ok(())
    }),
    | Site::LateCancel => Reacting::new(|_| Ok(())),
    | Site::PushRefused => Reacting::new(move |cx| {
      let element = cx.grab::<Marked>(IN)?;
      assert!(cx.push(OUT, element).is_err(), "nobody has asked for an element");
      pull(cx)
    }),
    | Site::SubstreamRefused => Reacting::new(|cx| {
      let element = cx.grab::<Marked>(IN)?;
      let outlet = SubSourceOutlet::new(cx, "unread", Unread);
      assert!(outlet.push(element).is_err(), "nobody reads the substream");
      pull(cx)
    }),
    | Site::GrabMismatch => Reacting::new(|cx| {
      assert!(cx.grab::<u8>(IN).is_err(), "the element is no number");
      pull(cx)
    }),
    | Site::GrabWith => Reacting::new(|cx| {
      assert!(cx.grab_with(IN, |element| element.is::<Marked>()).is_some_and(|marked| marked));
      pull(cx)
    }),
    | _ => return None,
  };
  let elements = if site == Site::LateCancel { Seats::none() } else { seats.clone() };
  if site == Site::LateCancel {
    stage.on_finish = Arc::new(move |cx| {
      cx.cancel(IN, Some(error(&seats, 0)));
      cx.push(OUT, 0_u32).map_err(StreamError::from_protocol)
    });
  }
  let mut line = Line::new(journal);
  line.run(line.source().via(elements.flow().via_stage(stage)), Attributes::none());
  match site {
    | Site::PushRefused => {},
    | _ => line.ask(),
  }
  Some(Box::new(move || {
    if site == Site::LateCancel {
      let got = line.receiver.sight().got;
      line.send(PLAIN);
      line.sender.act(Act::Complete);
      line.system.rest();
      return line.heard(got);
    }
    line.hear_behind(0)
  }))
}

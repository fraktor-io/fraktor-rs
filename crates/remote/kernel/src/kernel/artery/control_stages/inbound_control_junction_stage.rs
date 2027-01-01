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

//! The subject consumes control traffic without consuming demand (Control.scala:121-179).

use alloc::{boxed::Box, collections::BTreeMap, vec::Vec};
use core::{marker::PhantomData, mem};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_domain::artery_control_stage::{route_inbound_control, InboundControlAction as Route};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
};

use super::handles::{ControlMessageObserver, ControlMessageSubject, Registration};
use crate::kernel::{
  control_junction::{InboundControlAction, InboundControlJunction, JunctionMessage},
  sync::LockCell,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

/// Publishes controls to observers and forwards ordinary messages.
pub struct InboundControlJunctionStage<M>(PhantomData<fn(M)>);

impl<M> Default for InboundControlJunctionStage<M> {
  fn default() -> Self {
    Self::new()
  }
}

impl<M> InboundControlJunctionStage<M> {
  /// Creates a blueprint with a fresh subject on every materialization.
  #[must_use]
  pub const fn new() -> Self {
    Self(PhantomData)
  }
}

struct Subject<M> {
  junction: InboundControlJunction,
  observers: DropOneByOne<BTreeMap<u64, ControlMessageObserver<M>>>,
}

struct Junction<M>(Arc<LockCell<Subject<M>>>);

impl<M: Send + 'static> InHandler for Junction<M> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let item = cx.grab::<JunctionMessage<M>>(IN)?;
    let (route, action) = self.0.with(|s| {
      let route = route_inbound_control(item.is_control(), !s.junction.observer_ids().is_empty());
      (route, s.junction.on_push(item))
    });
    match (route, action) {
      | (Route::ForwardToNextStage, InboundControlAction::ForwardDownstream(value)) => {
        cx.push(OUT, value).map_err(StreamError::from_protocol)
      },
      | (Route::NotifyObservers, InboundControlAction::NotifyControl { observers, message, .. }) => {
        for id in observers {
          if let Some(observer) = self.0.with(|s| s.observers.get(&id).cloned()) {
            observer(Some(&message));
          }
        }
        cx.pull(IN).map_err(StreamError::from_protocol)
      },
      | (Route::DropUnobservedControl, InboundControlAction::NotifyControl { .. }) => {
        cx.pull(IN).map_err(StreamError::from_protocol)
      },
      | _ => Err(StreamError::from_message("inbound control junction rejected an active route")),
    }
  }
}

impl<M: Send + 'static> OutHandler for Junction<M> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.0.with(|s| s.junction.request(1)) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

impl<M: Send + 'static> FlowStage for InboundControlJunctionStage<M> {
  type Mat = ControlMessageSubject<M>;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new([input].into(), [output].into());
    logic.set_attributes(cx.inherited());

    logic.set_label("InboundControlJunction");
    let subject = Subject { junction: InboundControlJunction::new(), observers: DropOneByOne::default() };
    let state = Arc::new(LockCell::new(SpinLockFactory.new_lock(), subject));
    let add = state.clone();
    let attach = logic.async_callback(move |_, (observer, ready): Registration<M>| {
      let id = add.with(|s| s.junction.attach()).ok_or_else(|| StreamError::from_message("subject stopped"))?;
      drop(add.with(|s| s.observers.insert(id, observer)));
      if let Some(callback) = ready {
        callback();
      }
      Ok(())
    });
    let remove = state.clone();
    let detach = logic.async_callback(move |_, observer| {
      remove.with(|s| {
        let ids: Vec<_> = s.observers.iter().filter_map(|(id, o)| Arc::ptr_eq(o, &observer).then_some(*id)).collect();
        for id in ids {
          s.junction.detach(id);
          s.observers.remove(&id);
        }
      });
      Ok(())
    });
    logic.set_in_handler(0, Box::new(Junction(state.clone())));
    logic.set_out_handler(0, Box::new(Junction(state.clone())));
    logic.set_post_stop(move || {
      let observers = state.with(|s| {
        s.junction.stop();
        mem::take(&mut s.observers)
      });
      for (_, observer) in observers {
        observer(None);
      }
    });
    Ok((logic, ControlMessageSubject::new(attach, detach)))
  }
}

impl<M: Send + 'static> TypedFlowStage for InboundControlJunctionStage<M> {
  type In = JunctionMessage<M>;
  type Out = M;
}

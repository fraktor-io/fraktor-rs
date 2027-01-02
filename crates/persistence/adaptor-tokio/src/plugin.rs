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

//! Selects the execution context for every journal and snapshot operation.

use std::{future::Future, panic::resume_unwind, sync::Arc};

use fraktor_actor_kernel::kernel::UserValue;
use tokio::runtime::Handle;

use crate::{entered::Entered, plugin_workers::PluginWorkers, TokioPortFuture};

pub(crate) enum Plugin<T> {
  External(Entered<T>),
  Owned(Arc<Entered<T>>, PluginWorkers),
}

impl<T: Send + Sync + 'static> Plugin<T> {
  pub(crate) const fn external(inner: T, handle: Handle) -> Self {
    Self::External(Entered::new(inner, handle))
  }

  pub(crate) fn owned(inner: T, executor: PluginWorkers) -> Self {
    Self::Owned(Arc::new(Entered::new(inner, executor.handle.clone())), executor)
  }

  pub(crate) fn call<'a, A, F, Task, R, E>(
    &'a self,
    args: A,
    inline: impl FnOnce(&'a T, A) -> F,
    owned: impl FnOnce(Arc<Entered<T>>, A) -> Task,
    unavailable: fn(Box<str>) -> E,
  ) -> TokioPortFuture<F>
  where
    F: Future<Output = Result<R, E>>,
    Task: Future<Output = Result<R, E>> + Send + 'static,
    R: Send + 'static,
    E: Send + 'static,
  {
    let (args, inline, owned) = (UserValue::new(args), UserValue::new(inline), UserValue::new(owned));
    match self {
      | Self::External(plugin) => {
        let _entered = plugin.handle.enter();
        TokioPortFuture::new(plugin.handle.clone(), inline.into_inner()(plugin, args.into_inner()))
      },
      | Self::Owned(plugin, executor) => {
        let accepted =
          executor.acquire().map(|lease| (lease, owned.into_inner()(Arc::clone(plugin), args.into_inner())));
        let handle = executor.handle.clone();
        TokioPortFuture::owned(handle.clone(), async move {
          let Some((lease, call)) = accepted else {
            return Err(unavailable("persistence runtime closed".into()));
          };
          // Start on first poll. Dropping the reply detaches the task, including its lease.
          let task = handle.spawn(async move {
            let _lease = lease;
            call.await
          });
          match task.await {
            | Ok(reply) => reply,
            | Err(error) if error.is_panic() => resume_unwind(error.into_panic()),
            | Err(error) => Err(unavailable(error.to_string().into())),
          }
        })
      },
    }
  }
}

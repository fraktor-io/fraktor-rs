// SPDX-License-Identifier: Apache-2.0

//! Cooperative driver polling `ActorSystem::drive_async` on an Embassy executor.

use alloc::boxed::Box;
use core::{
  future::Future,
  mem::ManuallyDrop,
  pin::Pin,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use portable_atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{termination::TerminationFailure, ActorSystem, DriveControl},
    Terminated,
  },
  sync::Arc,
};
use fraktor_actor_port::TaskSpawner;

use crate::{EmbassyHost, EmbassyTaskSpawner, EmbassyWakeSignal};

type Outcome = Result<Terminated, TerminationFailure>;

struct PumpRequest {
  host: Arc<dyn EmbassyHost>,
  requested: AtomicBool,
}

impl PumpRequest {
  const VTABLE: RawWakerVTable =
    RawWakerVTable::new(Self::clone_raw, Self::wake_raw, Self::wake_by_ref_raw, Self::drop_raw);

  fn into_waker(request: Arc<Self>) -> Waker {
    let raw = RawWaker::new(Arc::into_raw(request).cast::<()>(), &Self::VTABLE);
    // SAFETY: `raw` owns one strong count of `Arc<PumpRequest>` and every
    // vtable entry maintains the reference count invariants.
    unsafe { Waker::from_raw(raw) }
  }

  unsafe fn clone_raw(data: *const ()) -> RawWaker {
    // SAFETY: `data` was created by `Arc::into_raw` and remains live here.
    let request = ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<Self>()) });
    let cloned = Arc::clone(&request);
    RawWaker::new(Arc::into_raw(cloned).cast::<()>(), &Self::VTABLE)
  }

  unsafe fn wake_raw(data: *const ()) {
    // SAFETY: `data` transfers one owned strong count from `RawWaker`.
    let request = unsafe { Arc::from_raw(data.cast::<Self>()) };
    request.wake_by_ref();
  }

  unsafe fn wake_by_ref_raw(data: *const ()) {
    // SAFETY: `data` was created by `Arc::into_raw` and remains borrowed here.
    let request = ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<Self>()) });
    request.wake_by_ref();
  }

  unsafe fn drop_raw(data: *const ()) {
    // SAFETY: `data` transfers the last owned strong count for this `RawWaker`.
    drop(unsafe { Arc::from_raw(data.cast::<Self>()) });
  }

  fn wake_by_ref(&self) {
    if !self.requested.swap(true, Ordering::AcqRel) {
      self.host.request_pump();
    }
  }
}

/// Drives an [`ActorSystem`] via [`ActorSystem::drive_async`] on an Embassy
/// cooperative event loop.
pub struct EmbassyDriver {
  driven: Pin<Box<dyn Future<Output = Outcome> + Send>>,
  request: Arc<PumpRequest>,
}

impl EmbassyDriver {
  /// Starts driving `system` with `control` and requests the initial pump on
  /// `host`.
  pub fn start(system: ActorSystem, control: Arc<DriveControl<EmbassyWakeSignal>>, host: Arc<dyn EmbassyHost>) -> Self {
    let join = EmbassyTaskSpawner.spawn(system.drive_async(control, EmbassyTaskSpawner));
    let driven = Box::pin(async move {
      let Ok(Ok(outcome)) = join.await;
      outcome
    });
    let request = Arc::new(PumpRequest { host, requested: AtomicBool::new(false) });
    request.wake_by_ref();
    Self { driven, request }
  }

  /// Polls the system driver for one cooperative turn, returning the
  /// termination outcome once the system has shut down. After a failure of the
  /// root guardian it never does, as in Pekko.
  pub fn pump(&mut self) -> Poll<Outcome> {
    self.request.requested.store(false, Ordering::Release);
    let waker = PumpRequest::into_waker(Arc::clone(&self.request));
    self.driven.as_mut().poll(&mut Context::from_waker(&waker))
  }
}

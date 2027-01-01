// SPDX-License-Identifier: Apache-2.0

//! Weak-reference cooperative pump for an Embassy actor system.

use alloc::boxed::Box;
use core::{
  fmt,
  future::Future,
  mem::ManuallyDrop,
  pin::Pin,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use portable_atomic::{AtomicU8, Ordering};

use fraktor_actor_kernel::kernel::{
  actor::{
    system_driver::{DriveEnd, DriveStep, DriverAttachError, SystemDriver},
    ClassicActorSystemProvider,
  },
  sync::Arc,
};
use fraktor_actor_port::AsyncWakeSignal;

use crate::{pump_setup::EmbassyPumpSetup, EmbassyHost, EmbassyWakeSignal};

const STATE_IDLE: u8 = 0;
const STATE_IN_PUMP: u8 = 1;
const STATE_IN_PUMP_WOKEN: u8 = 2;
const STATE_REQUESTED: u8 = 3;
const STATE_DONE: u8 = 4;

struct PumpRequest {
  host: Arc<dyn EmbassyHost>,
  state: AtomicU8,
}

impl PumpRequest {
  const VTABLE: RawWakerVTable =
    RawWakerVTable::new(Self::clone_raw, Self::wake_raw, Self::wake_by_ref_raw, Self::drop_raw);

  fn new(host: Arc<dyn EmbassyHost>) -> Self {
    Self { host, state: AtomicU8::new(STATE_IDLE) }
  }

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

  fn enter_pump(&self) {
    if self.state.load(Ordering::Acquire) != STATE_DONE {
      self.state.store(STATE_IN_PUMP, Ordering::Release);
    }
  }

  fn finish_ready(&self) {
    if self.state.swap(STATE_REQUESTED, Ordering::AcqRel) != STATE_DONE {
      self.host.request_pump();
    }
  }

  fn finish_parked(&self) {
    if self.state.compare_exchange(STATE_IN_PUMP, STATE_IDLE, Ordering::AcqRel, Ordering::Acquire).is_err()
      && self.state.load(Ordering::Acquire) == STATE_IN_PUMP_WOKEN
    {
      self.state.store(STATE_REQUESTED, Ordering::Release);
      self.host.request_pump();
    }
  }

  fn finish_done(&self) {
    self.state.store(STATE_DONE, Ordering::Release);
  }

  fn wake_by_ref(&self) {
    let mut current = self.state.load(Ordering::Acquire);
    loop {
      let next = match current {
        | STATE_IDLE => STATE_REQUESTED,
        | STATE_IN_PUMP => STATE_IN_PUMP_WOKEN,
        | _ => return,
      };
      match self.state.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
        | Ok(_) => {
          if current == STATE_IDLE {
            self.host.request_pump();
          }
          return;
        },
        | Err(actual) => current = actual,
      }
    }
  }
}

/// Cooperatively drives an Embassy-configured actor system without owning it.
///
/// Created via [`attach`](Self::attach) on any classic or typed `ActorSystem`
/// started with [`EmbassyRuntimeSetup`](crate::EmbassyRuntimeSetup). The pump
/// holds a weak-reference [`SystemDriver`], so the application retains
/// ownership of the `ActorSystem`.
pub struct EmbassyPump {
  // Declared before `driver` so any pending wait cancels its host timer
  // before `SystemDriver::drop` detaches and settles termination.
  wait: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
  driver: SystemDriver,
  signal: Arc<EmbassyWakeSignal>,
  request: Arc<PumpRequest>,
}

impl EmbassyPump {
  /// Attaches a cooperative pump to `system` and requests the initial pump on
  /// its [`EmbassyHost`].
  ///
  /// Accepts either a classic `ActorSystem` or a typed `ActorSystem<T>`
  /// through [`ClassicActorSystemProvider`].
  ///
  /// # Errors
  ///
  /// Returns [`DriverAttachError::WrongSetup`] if `system` was not created
  /// with [`EmbassyRuntimeSetup`](crate::EmbassyRuntimeSetup), or another
  /// [`DriverAttachError`] variant if a driver is already attached or a manual
  /// turn is in progress.
  pub fn attach(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Result<Self, DriverAttachError> {
    let classic = system.classic_system();
    let Some(pump_setup) = classic.setup().get::<EmbassyPumpSetup>() else {
      return Err(DriverAttachError::WrongSetup("EmbassyRuntimeSetup"));
    };
    let driver = SystemDriver::attach(classic)?;
    let request = Arc::new(PumpRequest::new(pump_setup.host()));
    request.wake_by_ref();
    Ok(Self { wait: None, driver, signal: pump_setup.signal(), request })
  }

  /// Advances the system by at most one cooperative turn.
  ///
  /// Returns [`Poll::Pending`] while the system remains active, having either
  /// requested another pump (when more work is ready) or armed a wait on its
  /// [`EmbassyWakeSignal`] (when idle). Returns [`Poll::Ready`] with
  /// [`DriveEnd::Terminated`] once `when_terminated` completes,
  /// [`DriveEnd::Failed`] when it fails with the panic of a log handler, or
  /// [`DriveEnd::Released`] if the system was forcibly released without
  /// completing `when_terminated` (such as after a root guardian failure and
  /// owner drop).
  pub fn pump(&mut self) -> Poll<DriveEnd> {
    self.request.enter_pump();
    let waker = PumpRequest::into_waker(Arc::clone(&self.request));
    let mut cx = Context::from_waker(&waker);
    if let Some(wait) = self.wait.as_mut() {
      if let Poll::Ready(end) = self.driver.poll_end(&mut cx) {
        self.wait = None;
        self.request.finish_done();
        return Poll::Ready(end);
      }
      match wait.as_mut().poll(&mut cx) {
        | Poll::Ready(()) => {
          self.wait = None;
        },
        | Poll::Pending => {
          self.request.finish_parked();
          return Poll::Pending;
        },
      }
    }
    match self.driver.step() {
      | DriveStep::Finished(end) => {
        self.request.finish_done();
        Poll::Ready(end)
      },
      | DriveStep::Ready => {
        self.request.finish_ready();
        Poll::Pending
      },
      | DriveStep::Idle(limit) => {
        // Clear any wake recorded during `step()` itself before arming fresh
        // waiters for the upcoming idle period.
        self.request.enter_pump();
        if let Poll::Ready(end) = self.driver.poll_end(&mut cx) {
          self.request.finish_done();
          return Poll::Ready(end);
        }
        let signal = Arc::clone(&self.signal);
        let mut wait: Pin<Box<dyn Future<Output = ()> + Send>> =
          Box::pin(async move { signal.wait_async(limit).await });
        match wait.as_mut().poll(&mut cx) {
          | Poll::Ready(()) => {
            self.request.finish_ready();
          },
          | Poll::Pending => {
            if let Poll::Ready(end) = self.driver.poll_end(&mut cx) {
              drop(wait);
              self.request.finish_done();
              return Poll::Ready(end);
            }
            self.wait = Some(wait);
            self.request.finish_parked();
          },
        }
        Poll::Pending
      },
    }
  }

  /// Delivers a fired host timer `token` to the system's
  /// [`EmbassyWakeSignal`].
  #[must_use]
  pub fn on_timer(&self, token: u32) -> bool {
    self.signal.on_timer(token)
  }

  /// Returns the system's [`EmbassyWakeSignal`], for example to wake the pump
  /// from an ISR handoff channel.
  #[must_use]
  pub fn wake_signal(&self) -> &Arc<EmbassyWakeSignal> {
    &self.signal
  }
}

impl Drop for EmbassyPump {
  fn drop(&mut self) {
    self.request.finish_done();
  }
}

impl fmt::Debug for EmbassyPump {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("EmbassyPump").field("driver", &self.driver).field("waiting", &self.wait.is_some()).finish()
  }
}

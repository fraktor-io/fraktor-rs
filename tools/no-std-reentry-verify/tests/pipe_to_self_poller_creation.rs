// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! #150, #378, #420: MBT replay of the deferred-poller-creation runs of
//! `crates/actor/typed/specs/typed_pipe_to_self.qnt` on a `no_std`
//! host without a wait signal (`TestExecutionHost`), with zero production test hooks.

use std::{
  env, fmt,
  future::Future,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Condvar, Mutex,
  },
  task::{Context, Poll, Waker},
  thread::{self, ThreadId},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    scheduler::TaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::ActorError,
    Actor, ActorContext as ClassicActorContext, Props as ClassicProps,
  },
  dispatch::DispatcherPrerequisites,
  event::EventClass,
  executor::ShardBoundary,
  message::{Envelope, Message},
};
use fraktor_actor_port::{WakeSignal, WakeSignalFactory};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  adapter::classic::ClassicActorSystemOps,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::PipedFailure,
  props::Props as TypedProps,
};
use no_std_reentry_verify as _;
use serde::Deserialize;

const LIMIT: Duration = Duration::from_secs(10);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite())
    .map_or(1.0, |factor| factor.max(1.0));
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Frame {
  action: String,
  status: String,
  starts: usize,
  handled: Vec<String>,
  signals: Vec<String>,
  polls: usize,
  live: usize,
  map_runs: usize,
  dead_lettered: usize,
}

struct CondvarSignal(Mutex<bool>, Condvar);

impl WakeSignal for CondvarSignal {
  fn notify(&self) {
    *self.0.lock().unwrap() = true;
    self.1.notify_all();
  }

  fn wait(&self, timeout: Duration) -> bool {
    let ready = self.0.lock().unwrap();
    *self.1.wait_timeout_while(ready, timeout, |ready| !*ready).unwrap().0
  }
}

struct CondvarSignalFactory;
impl WakeSignalFactory for CondvarSignalFactory {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal(Mutex::new(false), Condvar::new()))
  }
}

type PoolTask = Box<dyn FnOnce() + Send>;
type GatePair = (mpsc::Sender<()>, mpsc::Receiver<()>);
/// A pool that runs every task it accepts: a task handed to it after it
/// shut down fails the test instead of being dropped.
struct GatedPoolExecutor {
  tx: Mutex<Option<mpsc::Sender<PoolTask>>>,
  async_mode: AtomicBool,
  /// The thread that armed the gate: only its own dispatch is held there.
  gate_armed: Mutex<Option<ThreadId>>,
  gate: Mutex<Option<GatePair>>,
}

impl GatedPoolExecutor {
  fn new(workers: usize, gate: GatePair) -> Arc<Self> {
    let (tx, rx) = mpsc::channel::<PoolTask>();
    let rx = Arc::new(Mutex::new(rx));
    for _ in 0..workers {
      let rx = Arc::clone(&rx);
      thread::spawn(move || loop {
        let Ok(task) = rx.lock().unwrap().recv() else { break };
        task();
      });
    }
    Arc::new(Self {
      tx: Mutex::new(Some(tx)),
      async_mode: AtomicBool::new(false),
      gate_armed: Mutex::new(None),
      gate: Mutex::new(Some(gate)),
    })
  }

  fn arm_gate(&self, owner: ThreadId) {
    *self.gate_armed.lock().unwrap() = Some(owner);
  }

  /// Drops an unentered gate so the waiting test thread fails fast with
  /// `Disconnected` instead of waiting for `LIMIT`.
  fn disarm_gate(&self) -> bool {
    let missed = self.gate_armed.lock().unwrap().take().is_some();
    if missed {
      drop(self.gate.lock().unwrap().take());
    }
    missed
  }

  fn shutdown(&self) {
    drop(self.tx.lock().unwrap().take());
  }
}

impl TaskExecutor for GatedPoolExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    if !self.async_mode.load(Ordering::SeqCst) {
      task();
      return;
    }
    let current = thread::current().id();
    if self.gate_armed.lock().unwrap().take_if(|owner| *owner == current).is_some() {
      if let Some((entered, release)) = self.gate.lock().unwrap().take() {
        let _sent = entered.send(());
        release.recv_timeout(dilated(LIMIT)).expect("poller creation gate was not released");
      }
    }
    let accepted = self.tx.lock().unwrap().as_ref().is_some_and(|tx| tx.send(task).is_ok());
    assert!(accepted, "a task was handed to the pool after it shut down");
  }
}

type FutureState = Mutex<(Option<&'static str>, Option<Waker>)>;

struct TrackedFuture {
  state: Arc<FutureState>,
  shared: Arc<Shared>,
}

impl TrackedFuture {
  fn new(state: Arc<FutureState>, shared: Arc<Shared>) -> Self {
    shared.live.fetch_add(1, Ordering::SeqCst);
    Self { state, shared }
  }
}

impl Future for TrackedFuture {
  type Output = Result<&'static str, &'static str>;
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // Counted under the lock, so a test thread that sees the poll also sees
    // the waker it left.
    let mut guard = self.state.lock().unwrap();
    self.shared.polls.fetch_add(1, Ordering::SeqCst);
    if let Some(value) = guard.0.take() {
      thread::sleep(self.shared.ready_poll_delay);
      Poll::Ready(Ok(value))
    } else {
      guard.1 = Some(cx.waker().clone());
      Poll::Pending
    }
  }
}

impl Drop for TrackedFuture {
  fn drop(&mut self) {
    self.shared.live.fetch_sub(1, Ordering::SeqCst);
  }
}

#[derive(Default)]
struct Shared {
  starts: AtomicUsize,
  handled: Mutex<Vec<String>>,
  signals: Mutex<Vec<String>>,
  polls: AtomicUsize,
  live: AtomicUsize,
  map_runs: AtomicUsize,
  dead_lettered: AtomicUsize,
  stopped: AtomicBool,
  actor_b_path: Mutex<Option<ActorPath>>,
  /// How long a poll that finds the future ready takes, to hold the replay
  /// between that poll and the release of the future.
  ready_poll_delay: Duration,
}

/// A boundary that reports the platform's monotonic clock, so that the
/// system's scheduler advances when the host drives it.
struct ClockBoundary(Instant);

impl ShardBoundary for ClockBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.0.elapsed())
  }
}

struct DeadLetterCounter(Arc<Shared>);

impl Actor for DeadLetterCounter {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(dead) = message.downcast_ref::<DeadLetter>() {
      let to_actor = self.0.actor_b_path.lock().unwrap().as_ref() == Some(&dead.recipient().path());
      if to_actor && dead.message().payload_type_name().contains("AdaptMessage") {
        self.0.dead_lettered.fetch_add(1, Ordering::SeqCst);
      }
    }
    Ok(())
  }
}

/// Actor A arms the gate and creates the poller only once the test thread
/// signals it, after its `tell` has returned and after both actors finished
/// starting synchronously before `async_mode` was enabled: a dispatcher's
/// executor hands a queued task over on whichever thread is already handing
/// tasks over, so A's own dispatch of the poller actor reaches the gate on
/// A's thread only while no other thread is inside the dispatcher.
fn creator_behavior(
  pool: Arc<GatedPoolExecutor>,
  go_rx: mpsc::Receiver<()>,
  done_tx: mpsc::Sender<()>,
) -> Behavior<bool> {
  let go_rx = Mutex::new(go_rx);
  Behaviors::receive(move |ctx, create| {
    if create {
      go_rx.lock().unwrap().recv_timeout(dilated(LIMIT)).expect("actor A was not signalled to create");
      pool.arm_gate(thread::current().id());
      ctx.pipe_to_self(async { Ok::<(), ()>(()) }, |_| false);
      assert!(!pool.disarm_gate(), "actor A completed pipe_to_self without entering the poller-creation gate");
      let _sent = done_tx.send(());
    }
    Behaviors::same()
  })
}

fn actor_b_behavior(
  shared: Arc<Shared>,
  wait_before: mpsc::Receiver<()>,
  wait_after: mpsc::Receiver<()>,
  piped_tx: mpsc::Sender<()>,
) -> Behavior<ActorBCmd> {
  let (wait_before, wait_after) = (Arc::new(Mutex::new(wait_before)), Arc::new(Mutex::new(wait_after)));
  Behaviors::supervise(Behaviors::setup(move |_ctx| {
    shared.starts.fetch_add(1, Ordering::SeqCst);
    let (on_msg, on_sig) = (Arc::clone(&shared), Arc::clone(&shared));
    let (wait_rx, after_rx, piped) = (Arc::clone(&wait_before), Arc::clone(&wait_after), piped_tx.clone());
    Behaviors::try_receive_with_signal(
      move |ctx, msg| match msg {
        | ActorBCmd::PipeDeferred(state) => {
          wait_rx.lock().unwrap().recv_timeout(dilated(LIMIT)).expect("actor B was not signalled to pipe");
          let map_shared = Arc::clone(&on_msg);
          ctx.pipe_to_self(TrackedFuture::new(state, Arc::clone(&on_msg)), move |res| {
            map_shared.map_runs.fetch_add(1, Ordering::SeqCst);
            match res {
              | Ok(v) | Err(PipedFailure::Failed(v)) => ActorBCmd::Got(v),
              | Err(PipedFailure::Panicked(panic)) => panic!("the piped future panicked: {panic}"),
            }
          });
          let _sent = piped.send(());
          let _ = after_rx.lock().unwrap().recv_timeout(dilated(LIMIT));
          Ok(Behaviors::same())
        },
        | ActorBCmd::Got(v) => {
          on_msg.handled.lock().unwrap().push(v.to_owned());
          Ok(Behaviors::same())
        },
        | ActorBCmd::Fail => Err(ActorError::from(fmt::Error)),
        | ActorBCmd::Stop => Ok(Behaviors::stopped()),
      },
      move |_ctx, signal| {
        match signal {
          | Signal::PreRestart => on_sig.signals.lock().unwrap().push("PreRestart".to_owned()),
          | Signal::PostStop => on_sig.stopped.store(true, Ordering::SeqCst),
          | _ => {},
        }
        Ok(Behaviors::unhandled())
      },
    )
  }))
  .on_failure::<fmt::Error>(SupervisorStrategy::restart())
}

#[derive(Clone)]
enum ActorBCmd {
  PipeDeferred(Arc<FutureState>),
  Got(&'static str),
  Fail,
  Stop,
}

struct DeferredHarness {
  system: Option<ActorSystem>,
  pool: Arc<GatedPoolExecutor>,
  shared: Arc<Shared>,
  actor_a: ActorRef<bool>,
  actor_b: ActorRef<ActorBCmd>,
  entered_rx: mpsc::Receiver<()>,
  a_go_tx: Option<mpsc::Sender<()>>,
  release_tx: Option<mpsc::Sender<()>>,
  a_done_rx: mpsc::Receiver<()>,
  b_go_tx: Option<mpsc::Sender<()>>,
  b_after_pipe_tx: Option<mpsc::Sender<()>>,
  b_piped_rx: mpsc::Receiver<()>,
  future_b: Option<Arc<FutureState>>,
  piped_ready: bool,
  actor_stopped_before_system_stop: bool,
}

impl DeferredHarness {
  fn new(ready_poll_delay: Duration) -> Self {
    let ((entered_tx, entered_rx), (release_tx, release_rx)) = (mpsc::channel(), mpsc::channel());
    let pool = GatedPoolExecutor::new(3, (entered_tx, release_rx));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::clone(&pool) as Arc<dyn TaskExecutor>));
    let mut system = ActorSystem::with_setup("PipePollerMbt", Arc::new(ClockBoundary(Instant::now())), setup);
    let shared = Arc::new(Shared { ready_poll_delay, ..Shared::default() });
    let counted = Arc::clone(&shared);
    let counter = system.actor_of(ClassicProps::new(move || DeadLetterCounter(Arc::clone(&counted))));
    system.event_stream().subscribe(Some(counter), EventClass::of::<DeadLetter>());

    let ((a_done_tx, a_done_rx), (b_go_tx, b_go_rx)) = (mpsc::channel(), mpsc::channel());
    let (a_go_tx, a_go_rx) = mpsc::channel();
    let ((b_after_pipe_tx, b_after_pipe_rx), (b_piped_tx, b_piped_rx)) = (mpsc::channel(), mpsc::channel());
    let actor_a =
      system.spawn(creator_behavior(Arc::clone(&pool), a_go_rx, a_done_tx), "actor-a", &TypedProps::empty()).unwrap();
    let behavior_b = actor_b_behavior(Arc::clone(&shared), b_go_rx, b_after_pipe_rx, b_piped_tx);
    let actor_b = system.spawn(behavior_b, "actor-b", &TypedProps::empty()).unwrap();
    *shared.actor_b_path.lock().unwrap() = Some(actor_b.path().clone());
    Self::wait_until(Some(&mut system), || shared.starts.load(Ordering::SeqCst) == 1, "actor B did not start");
    // Enable async pool execution only after actor A and actor B have finished
    // starting synchronously, so no pool worker can still be inside
    // `ExecutionContextExecutor::execute` when actor A dispatches the poller.
    pool.async_mode.store(true, Ordering::SeqCst);

    Self {
      system: Some(system),
      pool,
      shared,
      actor_a,
      actor_b,
      entered_rx,
      a_go_tx: Some(a_go_tx),
      release_tx: Some(release_tx),
      a_done_rx,
      b_go_tx: Some(b_go_tx),
      b_after_pipe_tx: Some(b_after_pipe_tx),
      b_piped_rx,
      future_b: None,
      piped_ready: false,
      actor_stopped_before_system_stop: false,
    }
  }

  fn signal_once(slot: &mut Option<mpsc::Sender<()>>) {
    if let Some(tx) = slot.take() {
      let _sent = tx.send(());
    }
  }

  /// Releases actor B and a creation held at the gate, waiting for that
  /// creation to finish, then terminates the system, drives it to its end,
  /// and shuts its pool down once no task can reach it any more.
  fn stop(&mut self) {
    Self::signal_once(&mut self.b_after_pipe_tx);
    if let Some(release) = self.release_tx.take() {
      let _sent = release.send(());
      let _finished = self.a_done_rx.recv_timeout(dilated(LIMIT));
    }
    if let Some(mut system) = self.system.take() {
      let terminated = system.terminate();
      Self::wait_until(Some(&mut system), || terminated.is_completed(), "the system did not terminate");
    }
    self.pool.shutdown();
  }

  /// Waits until `cond` holds, running the scheduler work whose time has
  /// come meanwhile, as a host without a scheduler thread drives it.
  fn wait_until(mut system: Option<&mut ActorSystem>, mut cond: impl FnMut() -> bool, msg: &str) {
    let (start, limit) = (Instant::now(), dilated(LIMIT));
    while !cond() {
      if let Some(system) = system.as_deref_mut() {
        system.run_until_idle();
      }
      assert!(start.elapsed() < limit, "{msg}");
      thread::sleep(Duration::from_millis(1));
    }
  }

  fn snapshot(&self, action: &str) -> Frame {
    let actor_stopped =
      self.actor_stopped_before_system_stop || (self.system.is_some() && self.shared.stopped.load(Ordering::SeqCst));
    Frame {
      action: action.to_owned(),
      status: if actor_stopped { "stopped".to_owned() } else { "running".to_owned() },
      starts: self.shared.starts.load(Ordering::SeqCst),
      handled: self.shared.handled.lock().unwrap().clone(),
      signals: self.shared.signals.lock().unwrap().clone(),
      polls: self.shared.polls.load(Ordering::SeqCst),
      live: self.shared.live.load(Ordering::SeqCst),
      map_runs: self.shared.map_runs.load(Ordering::SeqCst),
      dead_lettered: self.shared.dead_lettered.load(Ordering::SeqCst),
    }
  }

  fn step(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "pipePendingWhilePollerCreating" | "pipeReadyWhilePollerCreating" => {
        self.piped_ready = action.starts_with("pipeReady");
        let ready = self.piped_ready.then_some("ok");
        let state_b = Arc::new(FutureState::new((ready, None)));
        self.future_b = Some(Arc::clone(&state_b));
        self.actor_b.tell(ActorBCmd::PipeDeferred(state_b));
        self.actor_a.tell(true);
        Self::signal_once(&mut self.a_go_tx);
        self.entered_rx.recv_timeout(dilated(LIMIT)).expect("actor A did not enter poller creation");
        self.b_go_tx.take().unwrap().send(()).unwrap();
        self.b_piped_rx.recv_timeout(dilated(LIMIT)).expect("actor B blocked while poller was creating");
      },
      | "restartActor" => {
        let prev = self.shared.starts.load(Ordering::SeqCst);
        self.actor_b.tell(ActorBCmd::Fail);
        Self::signal_once(&mut self.b_after_pipe_tx);
        Self::wait_until(
          self.system.as_mut(),
          || self.shared.starts.load(Ordering::SeqCst) == prev + 1,
          "actor B did not restart",
        );
      },
      | "stopActor" => {
        self.actor_b.tell(ActorBCmd::Stop);
        Self::signal_once(&mut self.b_after_pipe_tx);
        Self::wait_until(self.system.as_mut(), || self.shared.stopped.load(Ordering::SeqCst), "actor B did not stop");
      },
      | "pollerCreationCompletes" => {
        Self::signal_once(&mut self.b_after_pipe_tx);
        Self::signal_once(&mut self.release_tx);
        self.a_done_rx.recv_timeout(dilated(LIMIT)).expect("actor A did not finish poller creation");
        // A pending pipe stays with the poller after its first poll; a ready
        // one has sent its result once the actor handled it and the future
        // is dropped. The outcome comes from the pipe step, as a ready pipe
        // looks pending between its poll and the release of its future.
        let piped_ready = self.piped_ready;
        let state = self.future_b.as_ref().map(Arc::clone);
        Self::wait_until(
          self.system.as_mut(),
          || {
            let polled = self.shared.polls.load(Ordering::SeqCst) >= 1;
            let live = self.shared.live.load(Ordering::SeqCst);
            let sent = self.shared.handled.lock().unwrap().len() + self.shared.dead_lettered.load(Ordering::SeqCst);
            if piped_ready {
              live == 0 && sent == 1
            } else {
              let waker_installed = state.as_ref().is_some_and(|future| future.lock().unwrap().1.is_some());
              polled && waker_installed && live == 1 && sent == 0
            }
          },
          "deferred pipe was not polled on completion",
        );
      },
      | "complete(Ok)" => {
        let state = Arc::clone(self.future_b.as_ref().expect("no deferred future"));
        Self::wait_until(
          self.system.as_mut(),
          || state.lock().unwrap().1.is_some(),
          "first poll did not install a waker before complete(Ok)",
        );
        let waker = {
          let mut g = state.lock().unwrap();
          g.0 = Some("ok");
          g.1.take().expect("waker was installed by the first poll")
        };
        waker.wake();
        Self::wait_until(
          self.system.as_mut(),
          || {
            self.shared.live.load(Ordering::SeqCst) == 0
              && (self.shared.handled.lock().unwrap().len() == 1
                || self.shared.dead_lettered.load(Ordering::SeqCst) == 1)
          },
          "completed deferred future was neither handled nor dead-lettered",
        );
      },
      | "stopSystem" => {
        if self.piped_ready {
          // Select the delivery-before-stop interleaving deterministically:
          // let poller creation finish and actor B handle the ready adaptation
          // before starting system termination, so a slow ready poll cannot
          // race with actor B receiving `Terminate`.
          Self::signal_once(&mut self.b_after_pipe_tx);
          Self::signal_once(&mut self.release_tx);
          self.a_done_rx.recv_timeout(dilated(LIMIT)).expect("actor A did not finish poller creation");
          Self::wait_until(
            self.system.as_mut(),
            || {
              self.shared.polls.load(Ordering::SeqCst) == 1
                && self.shared.live.load(Ordering::SeqCst) == 0
                && self.shared.handled.lock().unwrap().len() == 1
            },
            "deferred ready pipe was not delivered before system stop",
          );
          let terminated = self.system.as_ref().expect("system already stopped").terminate();
          Self::wait_until(
            self.system.as_mut(),
            || terminated.is_completed() && self.shared.live.load(Ordering::SeqCst) == 0,
            "deferred future leaked on system stop",
          );
          self.stop();
        } else {
          // The system stops while the creation is held, and waits for it.
          // Actor B, still in the message that piped, holds the stop of the
          // user actors, and so of the poller, back until the poller has taken
          // the deferred pipe's first poll: the interleaving `stopSystem` from
          // `Deferred` describes.
          let terminated = self.system.as_ref().expect("system already stopped").terminate();
          Self::signal_once(&mut self.release_tx);
          self.a_done_rx.recv_timeout(dilated(LIMIT)).expect("actor A did not finish poller creation");
          Self::wait_until(
            self.system.as_mut(),
            || self.shared.polls.load(Ordering::SeqCst) == 1 && self.shared.live.load(Ordering::SeqCst) == 1,
            "deferred pipe was not polled while the system stopped",
          );
          Self::signal_once(&mut self.b_after_pipe_tx);
          Self::wait_until(
            self.system.as_mut(),
            || terminated.is_completed() && self.shared.live.load(Ordering::SeqCst) == 0,
            "deferred future leaked on system stop",
          );
          self.stop();
        }
      },
      | "stopSystemBehindStop" => {
        // Select the termination-before-delivery interleaving deterministically:
        // actor B stops while poller creation is still held, then poller
        // creation finishes and delivers the ready adaptation to dead letters
        // before system termination stops the dead-letter observer.
        self.actor_b.tell(ActorBCmd::Stop);
        Self::signal_once(&mut self.b_after_pipe_tx);
        Self::wait_until(self.system.as_mut(), || self.shared.stopped.load(Ordering::SeqCst), "actor B did not stop");
        self.actor_stopped_before_system_stop = true;
        Self::signal_once(&mut self.release_tx);
        self.a_done_rx.recv_timeout(dilated(LIMIT)).expect("actor A did not finish poller creation");
        Self::wait_until(
          self.system.as_mut(),
          || {
            self.shared.polls.load(Ordering::SeqCst) == 1
              && self.shared.live.load(Ordering::SeqCst) == 0
              && self.shared.dead_lettered.load(Ordering::SeqCst) == 1
          },
          "deferred ready pipe was not dead-lettered while the system stopped",
        );
        let terminated = self.system.as_ref().expect("system already stopped").terminate();
        Self::wait_until(
          self.system.as_mut(),
          || terminated.is_completed() && self.shared.live.load(Ordering::SeqCst) == 0,
          "deferred future leaked on system stop",
        );
        self.stop();
      },
      | other => panic!("unexpected action: {other}"),
    }
  }
}

impl Drop for DeferredHarness {
  fn drop(&mut self) {
    if !thread::panicking() {
      self.stop();
    }
  }
}

fn replay(frames: &[Frame]) -> Result<(), Box<(usize, Frame, Frame)>> {
  replay_with_ready_poll_delay(frames, Duration::ZERO)
}

fn replay_with_ready_poll_delay(
  frames: &[Frame],
  ready_poll_delay: Duration,
) -> Result<(), Box<(usize, Frame, Frame)>> {
  let mut harness = DeferredHarness::new(ready_poll_delay);
  for (i, frame) in frames.iter().enumerate() {
    harness.step(&frame.action);
    let actual = harness.snapshot(&frame.action);
    if actual != *frame {
      return Err(Box::new((i, frame.clone(), actual)));
    }
  }
  Ok(())
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct DeferredTraces {
  deferred_pipe_delivers_without_unrelated_messages_test: Vec<Frame>,
  deferred_pipe_survives_restart_test: Vec<Frame>,
  system_stop_releases_deferred_pipe_test: Vec<Frame>,
  deferred_pipe_after_actor_stop_is_dead_lettered_test: Vec<Frame>,
  deferred_ready_pipe_delivers_when_poller_creation_completes_test: Vec<Frame>,
  system_stop_delivers_the_deferred_ready_pipe_test: Vec<Frame>,
  system_stop_dead_letters_deferred_ready_pipe_test: Vec<Frame>,
}

#[test]
fn typed_pipe_to_self_deferred_replays_the_runs() {
  let t: DeferredTraces = itf::from_str(include_str!("typed_pipe_to_self_deferred_traces.json")).unwrap();
  for (name, frames) in [
    ("deferredPipeDeliversWithoutUnrelatedMessagesTest", &t.deferred_pipe_delivers_without_unrelated_messages_test),
    ("deferredPipeSurvivesRestartTest", &t.deferred_pipe_survives_restart_test),
    ("systemStopReleasesDeferredPipeTest", &t.system_stop_releases_deferred_pipe_test),
    ("deferredPipeAfterActorStopIsDeadLetteredTest", &t.deferred_pipe_after_actor_stop_is_dead_lettered_test),
    (
      "deferredReadyPipeDeliversWhenPollerCreationCompletesTest",
      &t.deferred_ready_pipe_delivers_when_poller_creation_completes_test,
    ),
    ("systemStopDeliversTheDeferredReadyPipeTest", &t.system_stop_delivers_the_deferred_ready_pipe_test),
    ("systemStopDeadLettersDeferredReadyPipeTest", &t.system_stop_dead_letters_deferred_ready_pipe_test),
  ] {
    if let Err(divergence) = replay(frames) {
      let (step, expected, actual) = *divergence;
      panic!("run {name} diverged at step {step} ({}): expected {expected:?}, got {actual:?}", expected.action);
    }
  }
}

#[test]
fn typed_pipe_to_self_deferred_replays_a_slow_ready_poll() {
  let t: DeferredTraces = itf::from_str(include_str!("typed_pipe_to_self_deferred_traces.json")).unwrap();
  for (name, frames, required_action) in [
    (
      "deferredReadyPipeDeliversWhenPollerCreationCompletesTest",
      &t.deferred_ready_pipe_delivers_when_poller_creation_completes_test,
      "pollerCreationCompletes",
    ),
    ("systemStopDeliversTheDeferredReadyPipeTest", &t.system_stop_delivers_the_deferred_ready_pipe_test, "stopSystem"),
    (
      "systemStopDeadLettersDeferredReadyPipeTest",
      &t.system_stop_dead_letters_deferred_ready_pipe_test,
      "stopSystemBehindStop",
    ),
  ] {
    assert!(frames.iter().any(|frame| frame.action == required_action), "the run {name} has no {required_action} step");
    if let Err(divergence) = replay_with_ready_poll_delay(frames, dilated(Duration::from_millis(50))) {
      let (step, expected, actual) = *divergence;
      panic!(
        "slow ready poll in {name} diverged at step {step} ({}): expected {expected:?}, got {actual:?}",
        expected.action
      );
    }
  }
}

#[test]
fn typed_pipe_to_self_deferred_rejects_dropping_wakeup() {
  let t: DeferredTraces =
    itf::from_str(include_str!("typed_pipe_to_self_deferred_drops_deferred_wakeup_traces.json")).unwrap();
  let (step, expected, actual) = *replay(&t.deferred_pipe_delivers_without_unrelated_messages_test).unwrap_err();
  assert_eq!((step, expected.action.as_str()), (2, "pollerCreationCompletes"));
  assert_eq!((expected.polls, expected.live), (0, 1));
  assert_eq!(actual, Frame { polls: 1, ..expected });
}

#[test]
fn typed_pipe_to_self_deferred_rejects_dropping_on_restart() {
  let t: DeferredTraces =
    itf::from_str(include_str!("typed_pipe_to_self_deferred_drops_deferred_on_restart_traces.json")).unwrap();
  let (step, expected, actual) = *replay(&t.deferred_pipe_survives_restart_test).unwrap_err();
  assert_eq!((step, expected.action.as_str()), (2, "restartActor"));
  assert_eq!((expected.polls, expected.live), (0, 0));
  assert_eq!(actual, Frame { live: 1, ..expected });
}

#[test]
fn typed_pipe_to_self_deferred_rejects_skipping_first_poll_at_system_stop() {
  let t: DeferredTraces =
    itf::from_str(include_str!("typed_pipe_to_self_deferred_skips_first_poll_at_system_stop_traces.json")).unwrap();
  let (step, expected, actual) = *replay(&t.system_stop_releases_deferred_pipe_test).unwrap_err();
  assert_eq!((step, expected.action.as_str()), (2, "stopSystem"));
  assert_eq!((expected.polls, expected.live), (0, 0));
  assert_eq!(actual, Frame { polls: 1, ..expected });
}

#[test]
fn typed_pipe_to_self_deferred_rejects_delivering_behind_system_stop() {
  let t: DeferredTraces =
    itf::from_str(include_str!("typed_pipe_to_self_deferred_delivers_behind_system_stop_traces.json")).unwrap();
  let (step, expected, actual) = *replay(&t.system_stop_dead_letters_deferred_ready_pipe_test).unwrap_err();
  assert_eq!((step, expected.action.as_str()), (2, "stopSystemBehindStop"));
  assert_eq!((expected.status.as_str(), expected.map_runs, expected.dead_lettered), ("running", 1, 0));
  assert_eq!(expected.handled, ["ok"]);
  assert_eq!(
    actual,
    Frame { status: "stopped".to_owned(), handled: Vec::new(), map_runs: 0, dead_lettered: 1, ..expected }
  );
}

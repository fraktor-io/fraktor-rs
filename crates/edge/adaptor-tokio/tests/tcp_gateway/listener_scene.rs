// SPDX-License-Identifier: Apache-2.0

//! Gateway or hub on a runtime that a test can keep busy, with the parent that restarts it and the devices that greet
//! it.
//!
//! The actors run on the dispatcher of the actor system. Only the tasks of the gateway need the busy runtime.

use std::{
  io::ErrorKind,
  net::{SocketAddr, TcpListener},
  sync::mpsc::{channel, Sender},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    supervision::{ActorError, Directive, SupervisorStrategy},
    Actor, ActorContext, Identify, Kill, PoisonPill, Props,
  },
  message::Message,
  timing::timeout::Timeout,
};
use fraktor_edge_adaptor_tokio::{hub::TokioEdgeHub, TokioEdgeGateway};
use fraktor_edge_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_port::frame::EdgeFrameKind;
use tokio::{
  net::{TcpListener as TokioListener, TcpStream},
  runtime::{Builder, Runtime},
  sync::{
    mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
    oneshot,
  },
};

use crate::{
  fixtures::{end_system, start_silent_system, MessageCollector, WatchCollector},
  raw_device::RawDevice,
  test_time::{dilated, within_deadline},
};

const PROFILE: EdgeProfile = EdgeProfile::constrained();
const RESTARTS: u32 = 1000;

/// Which actor owns the listeners.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ListenerOwner {
  Gateway,
  /// Hub with two listeners.
  Hub,
}

impl ListenerOwner {
  pub(crate) const fn listeners(self) -> usize {
    match self {
      | Self::Gateway => 1,
      | Self::Hub => 2,
    }
  }
}

/// Runtime with one worker for the tasks of the gateway.
struct Workers {
  runtime: Option<Runtime>,
  /// The worker is blocked until this is dropped.
  hold: Option<Sender<()>>,
}

impl Workers {
  fn new() -> Self {
    let runtime = Builder::new_multi_thread().worker_threads(1).enable_all().build().expect("a runtime");
    Self { runtime: Some(runtime), hold: None }
  }

  fn runtime(&self) -> &Runtime {
    self.runtime.as_ref().expect("the runtime lives as long as the scene")
  }

  /// Blocks the only worker, and returns once it is blocked.
  async fn hold(&mut self) {
    let (hold, held) = channel();
    let (began, begins) = oneshot::channel();
    drop(self.runtime().spawn(async move {
      began.send(()).expect("the test waits for this");
      assert!(held.recv().is_err(), "nothing is ever sent");
    }));
    within_deadline("the worker to be held", begins).await.expect("the task runs");
    self.hold = Some(hold);
  }

  /// Takes over the sockets, so that the runtime drives them.
  fn listen(&self, listeners: Vec<TcpListener>) -> Vec<TokioListener> {
    let _guard = self.runtime().enter();
    let take_over = |listener: TcpListener| {
      listener.set_nonblocking(true).expect("a socket of the runtime does not block");
      TokioListener::from_std(listener).expect("a listener of the runtime")
    };
    listeners.into_iter().map(take_over).collect()
  }
}

impl Drop for Workers {
  /// A failed test must not wait for a blocked worker.
  fn drop(&mut self) {
    self.hold = None;
    if let Some(runtime) = self.runtime.take() {
      runtime.shutdown_background();
    }
  }
}

/// Asks the [`Parent`] for a child from this recipe.
struct Start(Props);

/// Restarts its child after every failure, and tells the test.
struct Parent {
  restarts: UnboundedSender<()>,
  started: usize,
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Start(recipe)) = message.downcast_ref::<Start>() {
      self.started += 1;
      let child = context.actor_of(recipe.clone(), &format!("owner-{}", self.started))?;
      context.sender().tell(child, context.self_ref());
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let restarts = self.restarts.clone();
    SupervisorStrategy::one_for_one(RESTARTS).with_decider(move |_, _| {
      restarts.send(()).expect("the test still listens");
      Directive::Restart
    })
  }
}

fn answer_time() -> Timeout {
  Timeout::new(dilated(Duration::from_secs(10)))
}

pub(crate) struct ListenerScene {
  kind: ListenerOwner,
  system: ActorSystem,
  parent: ActorRef,
  restarts: UnboundedReceiver<()>,
  watcher: ActorRef,
  ends: UnboundedReceiver<ActorRef>,
  receiver: ActorRef,
  owner: ActorRef,
  addresses: Vec<SocketAddr>,
  /// Devices that have greeted the gateway and have no answer yet.
  waiting: Vec<RawDevice>,
  served: usize,
  turned_away: usize,
  workers: Workers,
}

impl ListenerScene {
  /// Starts the actor on free ports, and returns once it listens.
  pub(crate) async fn start(kind: ListenerOwner) -> Self {
    let workers = Workers::new();
    let mut system = start_silent_system("listener-owner");
    let (sender, restarts) = unbounded_channel();
    let parent = system.actor_of(Props::new(move || Parent { restarts: sender.clone(), started: 0 }));
    let (watcher, ends) = WatchCollector::spawn(&mut system);
    let (receiver, _messages) = MessageCollector::spawn(&mut system);
    let any_port = SocketAddr::from(([127, 0, 0, 1], 0));
    let listeners: Vec<_> = (0..kind.listeners()).map(|_| TcpListener::bind(any_port).expect("bind")).collect();
    let addresses = listeners.iter().map(|listener| listener.local_addr().expect("address")).collect();
    let owner = start_owner(kind, &parent, &receiver, &workers, listeners).await;
    Self {
      kind,
      system,
      parent,
      restarts,
      watcher,
      ends,
      receiver,
      owner,
      addresses,
      waiting: Vec::new(),
      served: 0,
      turned_away: 0,
      workers,
    }
  }

  /// Keeps every worker of the runtime of the gateway busy.
  pub(crate) async fn hold_workers(&mut self) {
    self.workers.hold().await;
  }

  pub(crate) async fn release_workers(&mut self) {
    self.workers.hold = None;
    self.hear_answers().await;
  }

  /// Lets a device greet the address `door`, and hears the answer if the gateway can give one.
  pub(crate) async fn greet(&mut self, door: usize) {
    match within_deadline("a connection", TcpStream::connect(self.addresses[door])).await {
      | Ok(stream) => {
        // A device that is dropped resets its connection, so a replay leaves no port behind.
        stream.set_zero_linger().expect("a connected socket");
        let mut device = RawDevice::new(stream);
        device.send(EdgeFrameKind::Handshake, &[0, 8, 0, 8]).await;
        self.waiting.push(device);
      },
      | Err(error) => {
        assert_eq!(error.kind(), ErrorKind::ConnectionRefused, "{error}");
        self.turned_away += 1;
      },
    }
    if self.workers.hold.is_none() {
      self.hear_answers().await;
    }
  }

  /// Waits until every device has been served or turned away.
  pub(crate) async fn hear_answers(&mut self) {
    for mut device in self.waiting.drain(..) {
      if device.is_acknowledged().await {
        self.served += 1;
      } else {
        self.turned_away += 1;
      }
    }
  }

  /// Lets the actor fail, and returns once its parent has restarted it.
  pub(crate) async fn restart_owner(&mut self) {
    self.owner.tell(Kill, self.owner.no_sender());
    within_deadline("the restart", self.restarts.recv()).await.expect("the parent runs");
    await_start(&self.owner).await;
  }

  /// Stops the actor, and returns once its watcher has heard of its end.
  pub(crate) async fn stop_owner(&mut self) {
    self.watcher.tell(self.owner.clone(), self.watcher.no_sender());
    self.owner.tell(PoisonPill, self.owner.no_sender());
    let ended = within_deadline("the end of the owner", self.ends.recv()).await.expect("the watcher runs");
    assert_eq!(ended, self.owner);
  }

  /// Starts the next actor on the addresses of the last one.
  pub(crate) async fn start_again(&mut self) {
    let bind = |address: &SocketAddr| TcpListener::bind(address).expect("the address is free");
    let listeners = self.addresses.iter().map(bind).collect();
    self.owner = start_owner(self.kind, &self.parent, &self.receiver, &self.workers, listeners).await;
  }

  pub(crate) const fn addresses(&self) -> usize {
    self.kind.listeners()
  }

  /// Number of addresses that somebody else can bind now.
  pub(crate) fn free_addresses(&self) -> usize {
    let is_free = |address: &&SocketAddr| match TcpListener::bind(address) {
      | Ok(_) => true,
      | Err(error) => {
        assert_eq!(error.kind(), ErrorKind::AddrInUse, "{error}");
        false
      },
    };
    self.addresses.iter().filter(is_free).count()
  }

  pub(crate) const fn served(&self) -> usize {
    self.served
  }

  pub(crate) const fn turned_away(&self) -> usize {
    self.turned_away
  }

  pub(crate) async fn shutdown(mut self) {
    self.workers.hold = None;
    end_system(&self.system).await;
  }
}

async fn start_owner(
  kind: ListenerOwner,
  parent: &ActorRef,
  receiver: &ActorRef,
  workers: &Workers,
  listeners: Vec<TcpListener>,
) -> ActorRef {
  let (executor, policy) = (workers.runtime().handle().clone(), EdgeOfflinePolicy::DropNewest);
  let mut listeners = workers.listen(listeners).into_iter();
  let recipe = match kind {
    | ListenerOwner::Gateway => {
      let listener = listeners.next().expect("a gateway has one listener");
      TokioEdgeGateway::new(listener, executor, PROFILE, policy, receiver.clone()).into_props()
    },
    | ListenerOwner::Hub => {
      let hub = TokioEdgeHub::new(executor, PROFILE, policy, receiver.clone());
      listeners.fold(hub, TokioEdgeHub::with_tcp_listener).into_props()
    },
  };
  let child = parent.ask_with_timeout(Start(recipe), answer_time()).await.expect("the parent answers");
  let owner = child.downcast_ref::<ActorRef>().expect("the child").clone();
  await_start(&owner).await;
  owner
}

/// Returns once `owner` has handled its start. An actor answers nobody before that.
async fn await_start(owner: &ActorRef) {
  let started = owner.ask_with_timeout(Identify::new(()), answer_time()).await;
  assert!(started.is_ok(), "the owner of the listeners starts");
}

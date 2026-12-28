// SPDX-License-Identifier: Apache-2.0

//! Replays the spec of a proxy's life on a `TokioEdgeHub` with real TCP connections.
//!
//! The proxies run on a dispatcher whose tasks wait until the walk lets them run. So a device can come
//! back while its proxy has yet to notice the end of the last connection, or while it is stopping. The
//! hub runs freely between these tasks.

use std::{
  collections::VecDeque,
  future::pending,
  io,
  net::SocketAddr,
  path::Path,
  result::Result as StdResult,
  sync::{Arc, Mutex, MutexGuard, PoisonError},
  time::Duration,
};

use fraktor_actor::adaptor::{spawn_system, std_dispatcher_prerequisites, SpawnedActorSystem};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup,
    supervision::ActorError, Actor, ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  message::Message,
  timing::timeout::Timeout,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_edge_adaptor_tokio::hub::{
  EdgeDeviceEvent, EdgeDeviceId, EdgeDisconnectPolicy, LookupDevice, TokioEdgeHub,
};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_port::frame::EdgeFrameKind;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};
use tokio::{
  net::{TcpListener, TcpStream},
  runtime::{Handle, Runtime},
  select,
  sync::{watch, Notify},
};

use crate::{
  raw_device::RawDevice,
  replay::{agreed_actions, assert_every_divergence, for_each_mutant, Divergence, LoggedDriver, SharedLog, SEED},
  test_time::{dilated, within_deadline},
};

const SPEC: &str = "specs/interface/edge_hub_lifecycle_contract.qnt";
const SAMPLES: usize = 60;
const STEPS: usize = 30;
const DEVICE: &str = "device";
const HUB_DISPATCHER: &str = "hub-dispatcher";
const ACTIONS: [&str; 5] = ["connect", "init", "leave", "proxyEnds", "proxyRuns"];

struct Held {
  /// `None` while tasks run freely, as they must while the actor system starts and stops.
  tasks: Mutex<Option<VecDeque<Runnable>>>,
  arrived: Notify,
  /// Number of tasks that have arrived so far.
  arrivals: watch::Sender<usize>,
  runtime: Handle,
}

/// Dispatcher that runs its tasks at once, or keeps each one until the walk runs it.
#[derive(Clone)]
struct HeldTasks(Arc<Held>);

impl HeldTasks {
  fn running_freely(runtime: Handle) -> Self {
    Self(Arc::new(Held { tasks: Mutex::new(None), arrived: Notify::new(), arrivals: watch::channel(0).0, runtime }))
  }

  fn tasks(&self) -> MutexGuard<'_, Option<VecDeque<Runnable>>> {
    self.0.tasks.lock().unwrap_or_else(PoisonError::into_inner)
  }

  fn hold(&self) {
    *self.tasks() = Some(VecDeque::new());
  }

  fn release(&self) {
    let held = self.tasks().take();
    held.into_iter().flatten().for_each(|task| self.run_freely(task));
  }

  fn run_freely(&self, task: Runnable) {
    drop(self.0.runtime.spawn(async move { task.run() }));
  }

  fn is_empty(&self) -> bool {
    self.tasks().as_ref().is_none_or(VecDeque::is_empty)
  }

  /// Runs the task that has waited longest, once there is one.
  async fn run_one(&self) {
    self.arrival().await;
    let task = self.tasks().as_mut().and_then(VecDeque::pop_front);
    task.expect("only the walk takes tasks").run();
  }

  async fn arrival(&self) {
    while self.is_empty() {
      self.0.arrived.notified().await;
    }
  }
}

impl DispatcherExecutor for HeldTasks {
  fn execute(&self, task: Runnable) -> StdResult<(), ExecutionFailure> {
    self.0.arrivals.send_modify(|count| *count += 1);
    let mut tasks = self.tasks();
    if let Some(held) = tasks.as_mut() {
      held.push_back(task);
      self.0.arrived.notify_one();
    } else {
      self.run_freely(task);
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for HeldTasks {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Asks the [`Listener`] what it has heard.
struct Report;

#[derive(Clone, Default)]
struct Heard {
  connects: usize,
  disconnects: usize,
  proxies: Vec<ActorRef>,
}

/// Event listener of the hub.
#[derive(Default)]
struct Listener(Heard);

impl Actor for Listener {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> StdResult<(), ActorError> {
    if message.downcast_ref::<Report>().is_some() {
      context.sender().tell(self.0.clone(), context.self_ref());
    }
    let Some(event) = message.downcast_ref::<EdgeDeviceEvent>() else {
      return Ok(());
    };
    let proxy = match event {
      | EdgeDeviceEvent::Connected { proxy, .. } => {
        self.0.connects += 1;
        proxy
      },
      | EdgeDeviceEvent::Disconnected { proxy, .. } => {
        self.0.disconnects += 1;
        proxy
      },
    };
    if !self.0.proxies.contains(proxy) {
      self.0.proxies.push(proxy.clone());
    }
    Ok(())
  }
}

/// What devices, the event listener, and those who look a device up can see, named as in the spec.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  served: usize,
  turned_away: usize,
  found: bool,
  connects: usize,
  disconnects: usize,
  proxies: usize,
}

struct Scene {
  system: SpawnedActorSystem,
  hub: ActorRef,
  listener: ActorRef,
  address: SocketAddr,
  proxies: HeldTasks,
  hub_tasks: HeldTasks,
  /// Connection that the hub has given to a proxy.
  current: Option<RawDevice>,
  /// Connection that the device has ended, unless the proxy has noticed.
  left: Option<RawDevice>,
  /// Connection that has greeted, but has no answer yet.
  newcomer: Option<RawDevice>,
  observed: Observed,
}

impl Scene {
  async fn new(policy: EdgeDisconnectPolicy) -> Self {
    let socket = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = socket.local_addr().expect("address");
    let runtime = Handle::current();
    let proxies = HeldTasks::running_freely(runtime.clone());
    let hub_tasks = HeldTasks::running_freely(runtime.clone());
    let other_tasks = HeldTasks::running_freely(runtime.clone());
    let one_message = Throughput::new(1);
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(proxies.clone()), one_message)
      .with_executor(HUB_DISPATCHER, Arc::new(hub_tasks.clone()), one_message)
      .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(other_tasks), one_message);
    let setup = ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(dispatchers);
    let (system, (hub, listener)) = spawn_system(&runtime.clone(), "hub-lifecycle", setup, |system| {
      let listener = system.actor_of(Props::new(Listener::default).with_dispatcher(INTERNAL_DISPATCHER_ID));
      let hub = TokioEdgeHub::new(runtime, EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest, listener.clone())
        .with_tcp_listener(socket)
        .with_disconnect_policy(policy)
        .with_event_listener(listener.clone())
        .with_authenticator(|_| EdgeDeviceId::new(DEVICE));
      (system.actor_of(hub.into_props().with_dispatcher(HUB_DISPATCHER)), listener)
    });
    let mut scene = Self {
      system,
      hub,
      listener,
      address,
      proxies,
      hub_tasks,
      current: None,
      left: None,
      newcomer: None,
      observed: Observed::default(),
    };
    scene.observe().await;
    scene.proxies.hold();
    scene
  }

  async fn act(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "connect" => {
        let pick = step.nondet_pick("greeting").ok_or_else(|| io::Error::other("the step picks no `greeting`"))?;
        self.connect(&String::deserialize(pick.clone())?).await;
      },
      | "leave" => {
        let mut device = self.current.take().ok_or_else(|| io::Error::other("no device is connected"))?;
        device.leave().await;
        self.left = Some(device);
        within_deadline("the proxy to be told", self.proxies.arrival()).await;
      },
      | "proxyRuns" => within_deadline("the proxy to look at its connections", self.run_proxy()).await,
      | "proxyEnds" => {
        let proxy = self.listener_report().await.proxies.pop().ok_or_else(|| io::Error::other("no proxy started"))?;
        within_deadline("the proxy to end", async {
          while !proxy.is_terminated() {
            self.run_one_message().await;
          }
        })
        .await;
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    self.observe().await;
    Ok(())
  }

  /// Greets the hub, and waits until the hub has been told.
  async fn connect(&mut self, greeting: &str) {
    // The hub has no message left, so its next task is for the greeting.
    let mut arrivals = self.hub_tasks.0.arrivals.subscribe();
    let before = *arrivals.borrow_and_update();
    let stream = within_deadline("a connection", TcpStream::connect(self.address)).await.expect("connect");
    let mut device = RawDevice::new(stream);
    // A handshake without a payload offers no session.
    let payload: &[u8] = if greeting == "valid" { &[0, 8, 0, 8] } else { &[] };
    device.send(EdgeFrameKind::Handshake, payload).await;
    self.newcomer = Some(device);
    within_deadline("the hub to take the greeting", arrivals.wait_for(|count| *count > before))
      .await
      .expect("the hub runs");
  }

  /// Lets a proxy handle one message. The hub waits, so that it cannot stop the proxy in the same run.
  async fn run_one_message(&self) {
    self.proxies.arrival().await;
    self.hub_tasks.hold();
    self.proxies.run_one().await;
    self.hub_tasks.release();
  }

  /// Runs the proxy until both connections have shown that it has looked at them, or until the hub stops
  /// it. The proxy sees the end of a connection before the next one, because it was told so first.
  async fn run_proxy(&mut self) {
    loop {
      while !self.proxies.is_empty() {
        self.run_one_message().await;
        if !self.is_found().await {
          self.left = None;
          return self.read_the_answer_to_a_stopped_proxy().await;
        }
      }
      if self.left.is_none() && self.newcomer.is_none() {
        return;
      }
      select! {
        () = self.proxies.arrival() => {},
        () = ended(&mut self.left) => self.left = None,
        answer = answered(&mut self.newcomer) => self.take_answer(answer),
      }
    }
  }

  /// A greeting that made the hub stop the proxy has been answered by then.
  async fn read_the_answer_to_a_stopped_proxy(&mut self) {
    if self.newcomer.is_some() {
      let answer = answered(&mut self.newcomer).await;
      self.take_answer(answer);
    }
  }

  fn take_answer(&mut self, served: bool) {
    let device = self.newcomer.take();
    if served {
      self.observed.served += 1;
      self.current = device;
    } else {
      self.observed.turned_away += 1;
    }
  }

  async fn is_found(&self) -> bool {
    let mut found = false;
    // The end of a proxy becomes a message of the hub only when the hub runs, so the first lookup may
    // still come before it.
    for _ in 0..2 {
      let lookup = LookupDevice::new(EdgeDeviceId::new(DEVICE).expect("a name"));
      let reply = self.hub.ask_with_timeout(lookup, answer_time()).await.expect("the hub answers");
      found = reply.downcast_ref::<Option<ActorRef>>().expect("the answer to a lookup").is_some();
    }
    found
  }

  async fn listener_report(&self) -> Heard {
    let reply = self.listener.ask_with_timeout(Report, answer_time()).await.expect("the listener answers");
    reply.downcast_ref::<Heard>().expect("a report").clone()
  }

  async fn observe(&mut self) {
    self.observed.found = self.is_found().await;
    let heard = self.listener_report().await;
    self.observed.connects = heard.connects;
    self.observed.disconnects = heard.disconnects;
    self.observed.proxies = heard.proxies.len();
  }

  async fn shutdown(self) {
    self.proxies.release();
    let ended = within_deadline("the actor system to stop", self.system.shutdown()).await;
    assert!(ended.is_ok(), "the actor system stops cleanly");
  }
}

fn answer_time() -> Timeout {
  Timeout::new(dilated(Duration::from_secs(5)))
}

/// Waits until the gateway has let the connection of `device` go.
async fn ended(device: &mut Option<RawDevice>) {
  match device {
    | Some(device) => drop(device.read_to_end().await),
    | None => pending().await,
  }
}

/// Waits for the answer to the greeting of `device`, and tells whether it is served.
async fn answered(device: &mut Option<RawDevice>) -> bool {
  match device {
    | Some(device) => device.is_acknowledged().await,
    | None => pending().await,
  }
}

struct HubDriver {
  scene: Option<Scene>,
  runtime: Runtime,
}

impl HubDriver {
  fn new() -> Self {
    Self { scene: None, runtime: Runtime::new().expect("a runtime") }
  }
}

impl Drop for HubDriver {
  fn drop(&mut self) {
    if let Some(scene) = self.scene.take() {
      self.runtime.block_on(scene.shutdown());
    }
  }
}

impl ReplayDriver for HubDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken().starts_with("init") {
      let pick = step.nondet_pick("chosen").ok_or_else(|| io::Error::other("the walk picks no policy"))?;
      let policy = match String::deserialize(pick.clone())?.as_str() {
        | "stopProxy" => EdgeDisconnectPolicy::StopProxy,
        | _ => EdgeDisconnectPolicy::KeepProxy,
      };
      let scene = self.runtime.block_on(Scene::new(policy));
      if let Some(earlier) = self.scene.replace(scene) {
        self.runtime.block_on(earlier.shutdown());
      }
      return Ok(());
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("no hub runs"))?;
    self.runtime.block_on(scene.act(step))
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("no hub runs"))?;
    Ok(scene.observed.clone())
  }
}

impl Driver for HubDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<HubDriver> for Observed {
  fn from_driver(driver: &HubDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the walks that start with the action `init` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(init: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(HubDriver::new(), &log);
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("edge_hub_lifecycle_contract/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("edge_hub_lifecycle {init}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: Some("edge_hub_lifecycle".to_string()),
          init: Some(init.to_string()),
          step: None,
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.to_string(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_proxy_lives_as_the_spec_says() {
  let (outcome, log) = replay("init");
  assert_eq!(agreed_actions(outcome, log), ACTIONS.map(str::to_owned).into());
}

/// Every walk below breaks one rule of a proxy's life. Each walk that disagrees must first do so in one
/// of the ways that the broken rule can show.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn hub_lifecycle_rejects_each_mutant() {
  type Way = (&'static str, &'static [&'static str]);

  let expected: [(&str, &[Way]); 8] = [
    // The model stops the proxy although a connection is on its way to it.
    ("initStopsAPromisedProxy", &[("proxyRuns", &["found", "served"]), ("proxyRuns", &["turnedAway"])]),
    // The model gives a stopping proxy to a device that comes back.
    ("initHandsOutAStoppingProxy", &[("connect", &["connects"])]),
    // The model lets a proxy run on that has lost its connection.
    ("initKeepsAnIdleProxy", &[("proxyRuns", &["found"])]),
    // The model stops a proxy that is to wait for its device.
    ("initStopsAKeptProxy", &[("proxyRuns", &["found"])]),
    // The model keeps a proxy that has never served a connection.
    ("initKeepsAnUnusedProxy", &[("proxyRuns", &["found"])]),
    // The model starts no proxy for the device that has come back.
    ("initForgetsTheWaiting", &[("proxyEnds", &["connects", "found", "proxies"])]),
    // The model tells the listener nothing about the end.
    ("initHidesTheEnd", &[("proxyEnds", &["disconnects"])]),
    // The model gives the device that has come back the proxy that has ended.
    ("initRevivesTheProxy", &[("proxyEnds", &["proxies"])]),
  ];
  for_each_mutant(&expected, |(mutant, ways)| {
    let (outcome, log) = replay(mutant);
    let allowed: Vec<_> = ways.iter().map(|(action, fields)| Divergence::new(action, fields)).collect();
    assert_every_divergence(mutant, outcome, log, &allowed);
  });
}

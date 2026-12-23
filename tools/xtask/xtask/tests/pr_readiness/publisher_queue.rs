// SPDX-License-Identifier: Apache-2.0
//! Replays publisher_queue.qnt (#2510). The driver queues runs by the concurrency block of the
//! workflow, as GitHub documents it. Each sweep is one real `pr-readiness` process whose GitHub
//! requests are held at every step of the model, so overlapping runs really interleave. #1 carries
//! the verdict and #2 has as many open review threads as the evidence version, so the statuses show
//! which evidence a run read.
//!
//! The writer's limit of 3 seconds per write runs on while a write is held. The walk holds the
//! write of the push run while another process reads and writes. If a slow machine holds it longer,
//! the writer gives the write up and the replay fails with `State invariant failed` at a later
//! step.
use std::{cell::RefCell, collections::BTreeMap, fs, process::Child, rc::Rc, thread, time::Duration};

use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{block, graph, merge_group_event, pr, sha, Run};

/// The published statuses: head to state and description.
type Statuses = BTreeMap<String, (String, String)>;

/// The workflow under replay, the subcommand that its sweep runs, and GitHub's answer to a read.
struct Publisher {
  workflow: &'static str,
  command:  &'static str,
  answer:   fn(Evidence, bool, &Statuses) -> Value,
}

const PR_READINESS: Publisher =
  Publisher { workflow: "../../../.github/workflows/pr-readiness.yml", command: "reconcile", answer: readiness };

fn readiness(seen: Evidence, readable: bool, shown: &Statuses) -> Value {
  let mut g = graph(2);
  for number in 1..=2 {
    pr(&mut g, number)["commits"]["nodes"][0]["commit"]["status"] =
      shown.get(&sha(number)).map_or(Value::Null, |(state, description)| {
        json!({"contexts":[{"context":"PR readiness","state":state.to_ascii_uppercase(),"description":description}]})
      });
  }
  if !seen.green {
    block(&mut g, 1);
  }
  if !readable {
    pr(&mut g, 1)["mergeable"] = json!("UNKNOWN");
  }
  let threads = (0..seen.version).map(|id| json!({"id":format!("t{id}"),"isResolved":false})).collect::<Vec<_>>();
  pr(&mut g, 2)["reviewThreads"] = json!({"totalCount":threads.len(),"nodes":threads,"pageInfo":{"hasNextPage":false}});
  g
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
struct Evidence {
  version: usize,
  green:   bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
struct Slot {
  live:        bool,
  read:        bool,
  writes:      bool,
  unconfirmed: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
struct View {
  latest:   Evidence,
  shown:    Evidence,
  active:   Slot,
  waiting:  Slot,
  late:     Slot,
  pushes:   BTreeMap<usize, Slot>,
  groups:   usize,
  unserved: usize,
  crowd:    usize,
}

/// How the workflow file queues its runs. The reviewed clauses are recognized by their text.
struct Queue {
  shared:         bool,
  push_own:       bool,
  group_own:      bool,
  cancels_active: bool,
  skips_jobs:     bool,
}

impl Queue {
  fn of(workflow: &str) -> Self {
    let doc: Value = pr_signal_yaml::parse(workflow.as_bytes()).unwrap();
    let block = &doc["concurrency"];
    let group = block["group"].as_str().unwrap().split_whitespace().collect::<Vec<_>>().join(" ");
    let by_event = ["${{ github.event_name != 'merge_group' }}", "${{ github.event_name == 'merge_group' }}"];
    let conditions = doc["jobs"].as_object().unwrap().values().filter_map(|job| job.get("if"));
    Self {
      shared:         group.ends_with("|| 'pr-readiness' }}"),
      push_own:       group.contains("github.event_name == 'push' && format('pr-readiness-push-{0}', github.sha)"),
      group_own:      group
        .contains("github.event_name == 'merge_group' && format('pr-readiness-run-{0}', github.run_id)"),
      cancels_active: block["cancel-in-progress"] == true,
      skips_jobs:     conditions.into_iter().any(|found| !by_event.iter().any(|reviewed| found == reviewed)),
    }
  }
}

/// A sweep that reads something other than what GitHub reports when it reads.
#[derive(Clone, Copy, PartialEq)]
enum Reads {
  Current,
  TriggerPayload,
  UnreadableAsReadable,
}

/// One real sweep, stopped at its next write or its next listing.
struct Process {
  child: Child,
  run:   Run,
  taken: usize,
}

impl Drop for Process {
  fn drop(&mut self) {
    // The process has normally exited. A replay that diverged leaves a held one.
    drop(self.child.kill());
    drop(self.child.wait());
  }
}

impl Process {
  fn hold(run: &Run, kind: &str) {
    fs::write(run.0.join("hold-next"), kind).unwrap();
    fs::rename(run.0.join("hold-next"), run.0.join("hold")).unwrap();
  }

  /// Lets the process run to its next request of this kind. False means that it exited first.
  fn run_to(&mut self, kind: &str) -> bool {
    let before = self.run.log(kind).lines().count();
    Self::hold(&self.run, kind);
    self.stops_at(kind, before)
  }

  // The process has its own time budget, so this wait ends.
  fn stops_at(&mut self, kind: &str, before: usize) -> bool {
    loop {
      if let Some(status) = self.child.try_wait().unwrap() {
        assert!(status.success(), "{}", self.run.log("stderr"));
        return false;
      }
      if self.run.log(kind).lines().count() > before {
        return true;
      }
      thread::sleep(Duration::from_millis(2));
    }
  }
}

#[derive(Default)]
struct Sweep {
  born:     Evidence,
  /// Its event is a push.
  own:      bool,
  skips:    bool,
  /// A merge_group run in the shared group reads no open pull request.
  group:    bool,
  readable: bool,
  slot:     Slot,
  process:  Option<Process>,
}

/// The part of the view that a fault changes first.
type Field = fn(&View) -> String;
type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  publisher: Publisher,
  queue:     Queue,
  reads:     Reads,
  latest:    Evidence,
  active:    Option<Sweep>,
  waiting:   Option<Sweep>,
  /// The run of an event that GitHub has not queued yet.
  late:      Option<Sweep>,
  pushes:    BTreeMap<usize, Option<Sweep>>,
  groups:    usize,
  unserved:  usize,
  crowd:     usize,
  published: Statuses,
  log:       Log,
}

impl Replay {
  fn view(&self) -> View {
    let version = self.published.get(&sha(2)).map_or(0, |(_, description)| {
      let threads = description.split(", ").nth(1).and_then(|part| part.split(' ').next()).unwrap();
      threads.parse().unwrap_or_else(|_| panic!("no thread count in {description}"))
    });
    let slot = |sweep: &Option<Sweep>| sweep.as_ref().map(|sweep| sweep.slot).unwrap_or_default();
    View {
      latest:   self.latest,
      shown:    Evidence { version, green: self.published.get(&sha(1)).is_some_and(|(state, _)| state == "success") },
      active:   slot(&self.active),
      waiting:  slot(&self.waiting),
      late:     slot(&self.late),
      pushes:   self.pushes.iter().map(|(id, sweep)| (*id, slot(sweep))).collect(),
      groups:   self.groups,
      unserved: self.unserved,
      crowd:    self.crowd,
    }
  }

  fn moves(&mut self, green: bool) {
    self.latest = Evidence { version: self.latest.version + 1, green };
  }

  fn run_of_newest(&self) -> Sweep {
    Sweep { born: self.latest, slot: Slot { live: true, ..Slot::default() }, ..Sweep::default() }
  }

  fn join(&mut self, sweep: Sweep) {
    if self.active.is_none() || (self.queue.shared && self.queue.cancels_active) {
      self.active = Some(sweep);
    } else if self.queue.shared {
      self.waiting = Some(sweep);
    } else {
      self.crowd += 1;
    }
  }

  fn sweep_of(&mut self, id: usize) -> &mut Option<Sweep> {
    if id == 1 {
      &mut self.active
    } else {
      self.pushes.get_mut(&(id - 1)).unwrap()
    }
  }

  fn answer(&self, sweep: &Sweep) -> Value {
    let seen = if self.reads == Reads::TriggerPayload { sweep.born } else { self.latest };
    (self.publisher.answer)(seen, sweep.readable, &self.published)
  }

  /// Starts the real sweep and lets it read. It stops at its first write or ends.
  fn read(&mut self, id: usize, readable: bool) {
    let Some(mut sweep) = self.sweep_of(id).take() else { return };
    if !sweep.skips && !sweep.group {
      sweep.readable = readable || self.reads == Reads::UnreadableAsReadable;
      let run = Run::new(2);
      run.set("graph-default", self.answer(&sweep));
      Process::hold(&run, "post");
      let event = if sweep.own { "push" } else { "workflow_run" };
      let child = run.command(self.publisher.command, event, json!({"action":"completed"})).spawn().unwrap();
      let mut process = Process { child, run, taken: 0 };
      sweep.slot.read = true;
      sweep.slot.writes = process.stops_at("post", 0);
      sweep.process = Some(process);
    }
    *self.sweep_of(id) = Some(sweep);
  }

  /// Lets the writes pass. The sweep stops when it lists the pull requests again.
  fn write(&mut self, id: usize) {
    let Some(mut sweep) = self.sweep_of(id).take() else { return };
    if let Some(process) = &mut sweep.process {
      sweep.slot.unconfirmed = process.run_to("list");
      sweep.slot.writes = false;
      let accepted = process.run.log("accepted");
      for line in accepted.lines().skip(process.taken) {
        let field = |key: &str| line.split_once(key).unwrap().1;
        let head = field("/statuses/").split(' ').next().unwrap().to_owned();
        let state = field("state=").split(' ').next().unwrap().to_owned();
        let description = field("description=").split(" -f ").next().unwrap().to_owned();
        self.published.insert(head, (state, description));
      }
      process.taken = accepted.lines().count();
    }
    *self.sweep_of(id) = Some(sweep);
  }

  /// Lets the sweep read again after its writes. It stops at a correction or ends.
  fn confirm(&mut self, id: usize) {
    let Some(mut sweep) = self.sweep_of(id).take() else { return };
    let answer = self.answer(&sweep);
    if let Some(process) = &mut sweep.process {
      process.run.set("graph-default", answer);
      sweep.slot.unconfirmed = false;
      sweep.slot.writes = process.run_to("post");
    }
    *self.sweep_of(id) = Some(sweep);
  }

  fn leave(&mut self, id: usize) {
    let next = if id == 1 { self.waiting.take() } else { None };
    *self.sweep_of(id) = next;
  }

  /// Runs the real publisher of a merge group head.
  fn serve_group(&mut self) {
    let run = Run::new(1);
    let head_ref = format!("refs/heads/gh-readonly-queue/main/pr-1-{}", "b".repeat(40));
    assert!(run.merge_group(merge_group_event(&head_ref)), "{}", run.log("stderr"));
    let accepted = run.log("accepted");
    assert!(accepted.contains(&format!("/statuses/{} ", sha(777))), "no status on the group head: {accepted}");
    self.groups -= 1;
    self.unserved -= 1;
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view())
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["world"], nondet: &["event"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let flag = |key: &str| bool::deserialize(step.nondet_picks.get(key).unwrap().clone());
    let id = || usize::deserialize(step.nondet_picks.get("id").unwrap().clone());
    match step.action_taken.as_str() {
      | "Start" => {},
      | "Completed" => {
        self.moves(flag("green")?);
        let skips = flag("skipped")? && self.queue.skips_jobs;
        self.join(Sweep { skips, ..self.run_of_newest() });
      },
      | "Delayed" => {
        self.moves(flag("green")?);
        self.late = Some(self.run_of_newest());
      },
      | "Joined" => {
        let late = self.late.take().unwrap();
        self.join(late);
      },
      | "Pushed" => {
        self.moves(flag("green")?);
        let sweep = Sweep { own: true, ..self.run_of_newest() };
        if self.queue.push_own {
          self.pushes.insert(id()?, Some(sweep));
        } else {
          self.join(sweep);
        }
      },
      | "GroupQueued" => {
        self.unserved += 1;
        if self.queue.group_own {
          self.groups += 1;
        } else {
          self.join(Sweep { group: true, ..self.run_of_newest() });
        }
      },
      | "GroupServed" => self.serve_group(),
      | "Read" => self.read(id()?, flag("readable")?),
      | "Wrote" => self.write(id()?),
      | "Confirmed" => self.confirm(id()?),
      | "Ended" => self.leave(id()?),
      | "Failed" => {
        let run = Run::new(2);
        run.fail("list-default");
        assert!(!run.sweep(), "a sweep that cannot list the pull requests must fail");
        assert!(run.log("accepted").is_empty(), "a failed sweep must not publish: {}", run.log("accepted"));
        self.leave(id()?);
      },
      | other => panic!("unexpected publisher queue event {other}"),
    }
    let view = self.view();
    self.log.borrow_mut().push((step.action_taken.clone(), view));
    Ok(())
  }
}

fn replay(workflow: &str, reads: Reads) -> (Result<()>, Vec<(String, View)>) {
  let log = Log::default();
  let driver = Replay {
    publisher: PR_READINESS,
    queue: Queue::of(workflow),
    reads,
    latest: Evidence::default(),
    active: None,
    waiting: None,
    late: None,
    pushes: BTreeMap::from([(1, None), (2, None)]),
    groups: 0,
    unserved: 0,
    crowd: 0,
    published: Statuses::new(),
    log: Rc::clone(&log),
  };
  let result = run_test(driver, Config {
    test_name:  "coalescedBurstTest".into(),
    gen_config: TestConfig {
      spec:        "../specs/publisher_queue.qnt".into(),
      main:        None,
      test:        "coalescedBurstTest".into(),
      max_samples: Some(1),
      seed:        "0x2510".into(),
    },
  });
  let steps = log.borrow().clone();
  (result, steps)
}

fn reviewed() -> String {
  fs::read_to_string(PR_READINESS.workflow).unwrap()
}

fn changed(from: &str, to: &str) -> String {
  let workflow = reviewed();
  assert_eq!(workflow.matches(from).count(), 1, "{from:?} must name one place in the workflow");
  workflow.replace(from, to)
}

#[test]
fn replays_a_burst_that_leaves_the_newest_evidence() {
  let (result, steps) = replay(&reviewed(), Reads::Current);
  result.unwrap_or_else(|err| panic!("{err:#}: {:?}", steps.last()));
  let shown = steps.iter().filter(|(event, _)| event == "Wrote").map(|(_, view)| view.shown.version);
  // The push run writes 6 over 7 and corrects itself after its second read.
  assert_eq!(shown.collect::<Vec<_>>(), [1, 4, 5, 7, 6, 7, 8, 10, 11, 13]);
}

/// Each fault must diverge from the reviewed walk at the step and field that it breaks.
#[test]
fn rejects_queues_and_reads_that_lose_the_newest_evidence() {
  let waits: Field = |v| format!("waiting {}", v.waiting.live);
  let writes: Field = |v| format!("active writes {}", v.active.writes);
  let pushes: Field = |v| format!("push {}", v.pushes[&1].live);
  let push = "github.event_name == 'push' && format('pr-readiness-push-{0}', github.sha)\n      || ";
  let group = "      || github.event_name == 'merge_group' && format('pr-readiness-run-{0}', github.run_id)\n";
  let sweeps = "    if: ${{ github.event_name != 'merge_group' }}\n";
  let skips =
    "    if: ${{ github.event_name != 'merge_group' && github.event.workflow_run.conclusion != 'skipped' }}\n";
  let cancels = changed("  cancel-in-progress: false\n", "  cancel-in-progress: true\n");
  let cases: [(&str, String, Reads, usize, &str, Field, &str); 7] = [
    (
      "a group per run",
      changed("|| 'pr-readiness' }}", "|| github.run_id }}"),
      Reads::Current,
      3,
      "Completed",
      |v| format!("beside {}", v.crowd),
      "beside 1",
    ),
    ("cancel-in-progress", cancels, Reads::Current, 3, "Completed", waits, "waiting false"),
    ("a push run in the shared group", changed(push, ""), Reads::Current, 14, "Pushed", pushes, "push false"),
    (
      "a merge_group run in the shared group",
      changed(group, ""),
      Reads::Current,
      16,
      "GroupQueued",
      |v| format!("merge groups {}", v.groups),
      "merge groups 0",
    ),
    ("a conditional sweep", changed(sweeps, skips), Reads::Current, 12, "Read", writes, "active writes false"),
    ("a payload read", reviewed(), Reads::TriggerPayload, 7, "Confirmed", writes, "active writes false"),
    (
      "unreadable as readable",
      reviewed(),
      Reads::UnreadableAsReadable,
      32,
      "Wrote",
      |v| format!("{:?}", v.shown),
      "Evidence { version: 8, green: true }",
    ),
  ];
  for (name, workflow, reads, at, event, field, found) in cases {
    let (result, steps) = replay(&workflow, reads);
    let err = result.expect_err(name);
    assert!(err.to_string().contains("State invariant failed"), "{name}: {err:#}");
    assert_eq!(steps.len(), at + 1, "{name}: first divergent step");
    let (last, view) = steps.last().unwrap();
    assert_eq!((last.as_str(), field(view).as_str()), (event, found), "{name}: divergent event and field at step {at}");
  }
}

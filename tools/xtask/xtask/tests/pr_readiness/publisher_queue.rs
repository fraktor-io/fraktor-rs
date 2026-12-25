// SPDX-License-Identifier: Apache-2.0
//! Replays publisher_queue.qnt for PR Readiness (#2510) and CI Success (#2211). The driver queues
//! runs by the concurrency block of the workflow, as GitHub documents it. Each sweep is one real
//! `pr-readiness` process whose GitHub requests are held at every step of the model, so overlapping
//! runs really interleave. #1 carries the verdict and #2 has as many open review threads as the
//! evidence version, so the statuses show which evidence a run read.
//!
//! The writer's limit of 3 seconds per write runs on while a write is held. The walk holds the
//! write of the push run while another process reads and writes. If a slow machine holds it longer,
//! the writer gives the write up and the replay fails with `State invariant failed` at a later
//! step.
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::{
  cell::RefCell,
  collections::BTreeMap,
  fs,
  io,
  process::Child,
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{block, ci_success::passed_runs, graph, merge_group_event, pr, sha, Run};

/// The published statuses: head to state and description.
type Statuses = BTreeMap<String, (String, String)>;

/// The workflow under replay and the walk of the model that has its events.
struct Publisher {
  workflow: &'static str,
  /// The fixed group that its runs share.
  group:    &'static str,
  walk:     &'static str,
  /// The subcommand that its sweep runs, and the status that the sweep publishes.
  command:  &'static str,
  context:  &'static str,
  /// Adds the evidence that only this publisher reads. The flag tells whether it is readable.
  evidence: fn(&Run, &mut Value, bool),
}

const PR_READINESS: Publisher = Publisher {
  workflow: "../../../.github/workflows/pr-readiness.yml",
  group:    "pr-readiness",
  walk:     "coalescedBurstTest",
  command:  "reconcile",
  context:  "PR readiness",
  evidence: mergeability,
};

const CI_SUCCESS: Publisher = Publisher {
  workflow: "../../../.github/workflows/ci-success.yml",
  group:    "ci-success",
  walk:     "ciSuccessBurstTest",
  command:  "ci-success",
  context:  "CI Success",
  evidence: passed_runs,
};

fn mergeability(_: &Run, g: &mut Value, readable: bool) {
  if !readable {
    pr(g, 1)["mergeable"] = json!("UNKNOWN");
  }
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
  /// The workflow has a push trigger.
  pushable: bool,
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
  pushable:       bool,
  shared:         bool,
  push_own:       bool,
  group_own:      bool,
  cancels_active: bool,
  skips_jobs:     bool,
}

impl Queue {
  fn of(publisher: &Publisher, workflow: &str) -> Self {
    let doc: Value = pr_signal_yaml::parse(workflow.as_bytes()).unwrap();
    let block = &doc["concurrency"];
    let group = block["group"].as_str().unwrap().split_whitespace().collect::<Vec<_>>().join(" ");
    let by_event = ["${{ github.event_name != 'merge_group' }}", "${{ github.event_name == 'merge_group' }}"];
    let conditions = doc["jobs"].as_object().unwrap().values().filter_map(|job| job.get("if"));
    Self {
      pushable:       doc["on"].get("push").is_some(),
      shared:         group == publisher.group || group.ends_with(&format!("|| '{}' }}}}", publisher.group)),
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
  child:  Child,
  run:    Run,
  taken:  usize,
  exited: bool,
}

#[cfg(unix)]
fn wait_for_group_exit(pgid: libc::pid_t) {
  let deadline = Instant::now() + Duration::from_secs(5);
  loop {
    let rc = unsafe { libc::kill(-pgid, 0) };
    if rc != 0 && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
      return;
    }
    unsafe {
      libc::kill(-pgid, libc::SIGKILL);
    }
    if Instant::now() >= deadline {
      return;
    }
    thread::sleep(Duration::from_millis(2));
  }
}

impl Drop for Process {
  fn drop(&mut self) {
    // The process has normally exited. A replay that diverged leaves a held one along with its
    // `mock-gh` child. Kill and reap the whole process group before `self.run` removes the
    // temporary directory (#2821).
    if !self.exited {
      #[cfg(unix)]
      let pgid = self.child.id() as libc::pid_t;
      #[cfg(unix)]
      unsafe {
        libc::kill(-pgid, libc::SIGKILL);
      }
      drop(self.child.kill());
      drop(self.child.wait());
      #[cfg(unix)]
      wait_for_group_exit(pgid);
    }
  }
}

impl Process {
  fn spawn(publisher: &Publisher, run: Run, event: &str) -> Self {
    let mut command = run.command(publisher.command, event, json!({"action":"completed"}));
    #[cfg(unix)]
    command.process_group(0);
    let child = command.spawn().unwrap();
    Self { child, run, taken: 0, exited: false }
  }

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
        self.exited = true;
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
  publisher: &'static Publisher,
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
      pushable: self.queue.pushable,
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
      // The run starts beside the active one, in a free place of the push runs.
      self.crowd += 1;
      if let Some(free) = self.pushes.values_mut().find(|place| place.is_none()) {
        *free = Some(sweep);
      }
    }
  }

  fn sweep_of(&mut self, id: usize) -> &mut Option<Sweep> {
    if id == 1 {
      &mut self.active
    } else {
      self.pushes.get_mut(&(id - 1)).unwrap()
    }
  }

  /// Sets what GitHub answers when the sweep reads.
  fn answer(&self, sweep: &Sweep, run: &Run) {
    let seen = if self.reads == Reads::TriggerPayload { sweep.born } else { self.latest };
    let mut g = graph(2);
    for number in 1..=2 {
      pr(&mut g, number)["commits"]["nodes"][0]["commit"]["status"] =
        self.published.get(&sha(number)).map_or(Value::Null, |(state, description)| {
          let state = state.to_ascii_uppercase();
          json!({"contexts":[{"context":self.publisher.context,"state":state,"description":description}]})
        });
    }
    if !seen.green {
      block(&mut g, 1);
    }
    let threads = (0..seen.version).map(|id| json!({"id":format!("t{id}"),"isResolved":false})).collect::<Vec<_>>();
    pr(&mut g, 2)["reviewThreads"] =
      json!({"totalCount":threads.len(),"nodes":threads,"pageInfo":{"hasNextPage":false}});
    (self.publisher.evidence)(run, &mut g, sweep.readable);
    run.set("graph-default", g);
  }

  /// Starts the real sweep and lets it read. It stops at its first write or ends.
  fn read(&mut self, id: usize, readable: bool) {
    let Some(mut sweep) = self.sweep_of(id).take() else { return };
    if !sweep.skips && !sweep.group {
      sweep.readable = readable || self.reads == Reads::UnreadableAsReadable;
      let run = Run::new(2);
      self.answer(&sweep, &run);
      Process::hold(&run, "post");
      let event = if sweep.own { "push" } else { "workflow_run" };
      let mut process = Process::spawn(self.publisher, run, event);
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
    if let Some(process) = &sweep.process {
      self.answer(&sweep, &process.run);
    }
    if let Some(process) = &mut sweep.process {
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
      | "Moved" => self.moves(flag("green")?),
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
        let code = run.exit_code_of(self.publisher.command, "workflow_run", json!({"action":"completed"}));
        assert_ne!(code, 0, "a sweep that cannot list the pull requests must fail");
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

fn replay(
  publisher: &'static Publisher,
  walk: &str,
  workflow: &str,
  reads: Reads,
) -> (Result<()>, Vec<(String, View)>) {
  let log = Log::default();
  let driver = Replay {
    publisher,
    queue: Queue::of(publisher, workflow),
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
    test_name:  walk.into(),
    gen_config: TestConfig {
      spec:        "../specs/publisher_queue.qnt".into(),
      main:        None,
      test:        walk.into(),
      max_samples: Some(1),
      seed:        "0x2510".into(),
    },
  });
  let steps = log.borrow().clone();
  (result, steps)
}

fn reviewed(publisher: &Publisher) -> String {
  fs::read_to_string(publisher.workflow).unwrap()
}

fn changed(publisher: &Publisher, from: &str, to: &str) -> String {
  let workflow = reviewed(publisher);
  assert_eq!(workflow.matches(from).count(), 1, "{from:?} must name one place in the workflow");
  workflow.replace(from, to)
}

/// The versions that the reviewed workflow shows, write by write.
fn shown_by_the_reviewed_queue(publisher: &'static Publisher) -> Vec<usize> {
  let (result, steps) = replay(publisher, publisher.walk, &reviewed(publisher), Reads::Current);
  result.unwrap_or_else(|err| panic!("{err:#}: {:?}", steps.last()));
  steps.iter().filter(|(event, _)| event == "Wrote").map(|(_, view)| view.shown.version).collect()
}

#[test]
fn replays_a_burst_that_leaves_the_newest_evidence() {
  // The push run writes 6 over 7 and corrects itself after its second read.
  assert_eq!(shown_by_the_reviewed_queue(&PR_READINESS), [1, 4, 5, 7, 6, 7, 8, 10, 11, 13]);
}

#[test]
fn replays_a_ci_success_burst_that_never_shows_older_evidence() {
  assert_eq!(shown_by_the_reviewed_queue(&CI_SUCCESS), [1, 4, 5, 6, 7, 9, 10, 12]);
}

/// With a group per run, the real CI Success sweep that read first writes its older success over
/// the newer failure. Its second read corrects that.
#[test]
fn overlapping_ci_success_runs_show_the_older_read_until_it_is_corrected() {
  let run_groups = changed(&CI_SUCCESS, "  group: ci-success\n", "  group: ${{ github.run_id }}\n");
  let (result, steps) = replay(&CI_SUCCESS, "runGroupsRegressTest", &run_groups, Reads::Current);
  result.unwrap_or_else(|err| panic!("{err:#}: {:?}", steps.last()));
  let shown = steps.iter().filter(|(event, _)| event == "Wrote").map(|(_, view)| view.shown);
  let evidence = |version, green| Evidence { version, green };
  assert_eq!(shown.collect::<Vec<_>>(), [evidence(2, false), evidence(1, true), evidence(2, false)]);
}

/// A fault: its name, workflow and reads, then the step, event, field and value that must diverge.
type Fault = (&'static str, String, Reads, usize, &'static str, Field, &'static str);

/// Each fault must diverge from the reviewed walk at the step and field that it breaks.
fn assert_rejected<const N: usize>(publisher: &'static Publisher, faults: [Fault; N]) {
  for (name, workflow, reads, at, event, field, found) in faults {
    let (result, steps) = replay(publisher, publisher.walk, &workflow, reads);
    let err = result.expect_err(name);
    assert!(err.to_string().contains("State invariant failed"), "{name}: {err:#}");
    assert_eq!(steps.len(), at + 1, "{name}: first divergent step");
    let (last, view) = steps.last().unwrap();
    assert_eq!((last.as_str(), field(view).as_str()), (event, found), "{name}: divergent event and field at step {at}");
  }
}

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
  let changed = |from: &str, to: &str| changed(&PR_READINESS, from, to);
  let reviewed = || reviewed(&PR_READINESS);
  let cancels = changed("  cancel-in-progress: false\n", "  cancel-in-progress: true\n");
  assert_rejected(&PR_READINESS, [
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
  ]);
}

#[test]
fn rejects_ci_success_queues_and_reads_that_lose_the_newest_evidence() {
  let waits: Field = |v| format!("waiting {}", v.waiting.live);
  let writes: Field = |v| format!("active writes {}", v.active.writes);
  let beside: Field = |v| format!("beside {}", v.crowd);
  let shown: Field = |v| format!("{:?}", v.shown);
  let changed = |from: &str, to: &str| changed(&CI_SUCCESS, from, to);
  let reviewed = || reviewed(&CI_SUCCESS);
  let run_groups = changed("  group: ci-success\n", "  group: ${{ github.run_id }}\n");
  let cancels = changed("  cancel-in-progress: false\n", "  cancel-in-progress: true\n");
  let skips = changed("  publish:\n", "  publish:\n    if: github.event.workflow_run.conclusion != 'skipped'\n");
  let pushes = changed("\non:\n", "\non:\n  push:\n    branches: [main]\n");
  let pushable: Field = |v| format!("push trigger {}", v.pushable);
  let green = "Evidence { version: 7, green: true }";
  assert_rejected(&CI_SUCCESS, [
    ("a push trigger", pushes, Reads::Current, 0, "Start", pushable, "push trigger true"),
    ("a group per run", run_groups, Reads::Current, 3, "Completed", beside, "beside 1"),
    ("cancel-in-progress", cancels, Reads::Current, 3, "Completed", waits, "waiting false"),
    ("a conditional job", skips, Reads::Current, 12, "Read", writes, "active writes false"),
    ("a payload read", reviewed(), Reads::TriggerPayload, 7, "Confirmed", writes, "active writes false"),
    ("unreadable as readable", reviewed(), Reads::UnreadableAsReadable, 23, "Wrote", shown, green),
  ]);
}

#[cfg(unix)]
#[test]
fn dropping_a_held_process_terminates_mock_gh_before_removing_dir() {
  for _ in 0..5 {
    let run = Run::new(1);
    let mut g = graph(1);
    pr(&mut g, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
    run.set("graph-default", g);
    Process::hold(&run, "post");
    let mut process = Process::spawn(&PR_READINESS, run, "workflow_run");
    assert!(process.stops_at("post", 0), "expected held process to stop at mock-gh post");
    let pgid = process.child.id() as libc::pid_t;
    let dir = process.run.0.clone();
    assert_eq!(unsafe { libc::kill(-pgid, 0) }, 0, "expected process group to be alive while held");
    drop(process);
    assert!(!dir.exists(), "temporary run directory should be removed cleanly");
    let rc = unsafe { libc::kill(-pgid, 0) };
    assert_eq!(rc, -1, "expected no process left in group {pgid}");
    assert_eq!(
      io::Error::last_os_error().raw_os_error(),
      Some(libc::ESRCH),
      "expected ESRCH after process group cleanup"
    );
  }
}

// SPDX-License-Identifier: Apache-2.0
// Replays tools/xtask/specs/pr_readiness_delivery.qnt through the `pr-readiness` binary. Each step
// is one CLI run on the same head SHA, and the state compares every write GitHub accepted.
use std::{
  cell::{Cell, RefCell},
  collections::BTreeSet,
  fs,
  rc::Rc,
  sync::OnceLock,
  thread,
};

use pr_readiness_domain::Delivery;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  *,
};
use serde_json::{json, Value};

use crate::{block, graph, pr, Run};

const SPEC: &str = "../specs/pr_readiness_delivery.qnt";
// Together the traces cover every action and a repair after a late write. The first also
// reaches every mutant.
const SEEDS: [&str; 2] = ["0x929", "0x924"];
const CLEAR: &str = "#1 No conflict, 0 unresolved review threads";
const DELIVERIES: [Delivery; 5] =
  [Delivery::Idle, Delivery::Settled, Delivery::InFlight, Delivery::Overtakable, Delivery::Blocked];

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Wire {
  accepted: Vec<String>,
  late: String,
  posts: usize,
  delivery: String,
  run_ok: bool,
  warning: bool,
  desired: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
  /// The late success lands after the repair instead of before it.
  LateSuccessLast,
  /// The repair run reads the acknowledged correction, not the late success that overwrote it.
  AckFirst,
  /// The reread does not show the write whose response was lost.
  UnobservedLoss,
}

#[derive(Default)]
struct Head {
  run: Option<Run>,
  wire: Wire,
  mutant: Option<Mutant>,
  steps: usize,
  injected: Rc<Cell<usize>>,
  observed: Rc<Cell<usize>>,
  covered: Rc<RefCell<BTreeSet<&'static str>>>,
  action: &'static str,
  trail: Rc<RefCell<Vec<(&'static str, Wire)>>>,
}

fn field(line: &str, key: &str) -> String {
  line.split(" -f ").find_map(|part| part.strip_prefix(key)).expect("status field").to_owned()
}

fn status(line: &str) -> (String, String) {
  (field(line, "state="), field(line, "description="))
}

fn evidence(blocked: bool, prior: Option<&(String, String)>) -> Value {
  let mut body = graph(1);
  if blocked {
    block(&mut body, 1);
  }
  pr(&mut body, 1)["commits"]["nodes"][0]["commit"]["status"] = match prior {
    | Some((state, description)) => {
      json!({"contexts":[{"context":"PR readiness","state":state.to_uppercase(),"description":description}]})
    },
    | None => Value::Null,
  };
  body
}

impl Head {
  fn run(&self) -> &Run {
    self.run.as_ref().expect("init runs first")
  }

  fn count(&self, log: &str) -> usize {
    self.run().log(log).lines().count()
  }

  fn queued(&self) -> Option<(String, String)> {
    fs::read_to_string(self.run().0.join("queued")).ok().map(|line| status(&line))
  }

  /// GitHub's latest status. A queued late write lands at the next run's first read.
  fn latest(&self, landed: bool) -> Option<(String, String)> {
    self.queued().filter(|_| landed).or_else(|| self.run().log("accepted").lines().last().map(status))
  }

  fn cover(&mut self, action: &'static str) {
    self.action = action;
    self.covered.borrow_mut().insert(action);
  }

  fn inject(&self, kind: Mutant, eligible: bool) -> bool {
    let hit = eligible && self.mutant == Some(kind) && self.injected.get() == 0;
    if hit {
      self.injected.set(self.steps);
    }
    hit
  }

  /// One run. The first two reads show `first`, later reads `rest`. `posts` scripts responses by
  /// offset from the run's first write.
  fn sweep(&mut self, first: Value, rest: Value, posts: &[(usize, &str)], desired: &str) {
    let r = self.run();
    let (reads, writes) = (self.count("graph"), self.count("post"));
    r.set(&format!("graph{reads}"), first.clone());
    r.set(&format!("graph{}", reads + 1), first);
    r.set("graph-default", rest);
    for (offset, response) in posts {
      fs::write(r.0.join(format!("post{}", writes + offset)), response).unwrap();
    }
    let before = r.log("summary").len();
    let run_ok = r.sweep();
    let summary = r.log("summary");
    let delivery = summary[before..]
      .lines()
      .find_map(|line| line.split(" delivery ").nth(1))
      .map_or("Idle", |rest| rest.split(',').next().unwrap())
      .to_owned();
    assert!(DELIVERIES.iter().any(|d| format!("{d:?}") == delivery), "unknown delivery {delivery}");
    self.wire = Wire {
      accepted: r.log("accepted").lines().map(|line| status(line).0).collect(),
      late: self.queued().map_or_else(|| "none".into(), |(state, _)| state),
      posts: self.count("post") - writes,
      delivery,
      run_ok,
      warning: r.log("stdout").contains("::warning::"),
      desired: desired.into(),
    };
  }

  fn late_success(&mut self) {
    self.cover("lateSuccess");
    let prior = self.latest(true);
    self.sweep(evidence(false, prior.as_ref()), evidence(true, prior.as_ref()), &[(0, "late")], "failure");
  }

  fn rejected_correction(&mut self) {
    self.cover("rejectedCorrection");
    let prior = self.latest(true);
    self.sweep(evidence(false, prior.as_ref()), evidence(true, prior.as_ref()), &[(1, "fail")], "failure");
  }

  fn confirmed_loss(&mut self) {
    self.cover("confirmedLoss");
    let prior = self.latest(true);
    let reread =
      if self.inject(Mutant::UnobservedLoss, true) { prior.clone() } else { Some(("success".into(), CLEAR.into())) };
    self.sweep(evidence(false, prior.as_ref()), evidence(false, reread.as_ref()), &[(0, "lost")], "success");
  }

  fn repair(&mut self, target: &str) {
    self.cover("repair");
    let late = self.queued().is_some();
    if late {
      self.covered.borrow_mut().insert("repair after late write");
    }
    let prior = self.latest(!self.inject(Mutant::AckFirst, late));
    if self.inject(Mutant::LateSuccessLast, late) {
      fs::remove_file(self.run().0.join("corrected")).unwrap();
    }
    let body = evidence(target == "failure", prior.as_ref());
    self.sweep(body.clone(), body, &[], target);
  }

  fn dispatch(&mut self, step: &Step) -> Result {
    switch!(step {
      init => {
        self.cover("init");
        self.run = Some(Run::new(1));
        self.wire = Wire {
          late: "none".into(),
          delivery: "Idle".into(),
          run_ok: true,
          desired: "none".into(),
          ..Wire::default()
        };
      },
      lateSuccess => self.late_success(),
      rejectedCorrection => self.rejected_correction(),
      confirmedLoss => self.confirmed_loss(),
      repair(target: String) => self.repair(&target),
    })
  }
}

impl State<Head> for Wire {
  fn from_driver(driver: &Head) -> Result<Self> {
    driver.observed.set(driver.steps);
    Ok(driver.wire.clone())
  }
}

impl Driver for Head {
  type State = Wire;

  fn step(&mut self, step: &Step) -> Result {
    self.steps += 1;
    let result = self.dispatch(step);
    self.trail.borrow_mut().push((self.action, self.wire.clone()));
    result
  }
}

type SeedBaseline = (Vec<(&'static str, Wire)>, BTreeSet<&'static str>);

fn seed0_baseline() -> &'static SeedBaseline {
  static BASELINE: OnceLock<SeedBaseline> = OnceLock::new();
  BASELINE.get_or_init(|| {
    let driver = Head::default();
    let trail = Rc::clone(&driver.trail);
    let covered = Rc::clone(&driver.covered);
    run_test(driver, config(&format!("late overwrite {}", SEEDS[0]), SEEDS[0])).unwrap();
    let trail = trail.borrow().clone();
    let covered = covered.borrow().clone();
    (trail, covered)
  })
}

#[test]
fn replays_late_overwrite() {
  let (first_covered, second_covered) = thread::scope(|scope| {
    let first = scope.spawn(|| seed0_baseline().1.clone());
    let second = scope.spawn(|| {
      let covered = Rc::default();
      let driver = Head { covered: Rc::clone(&covered), ..Head::default() };
      run_test(driver, config(&format!("late overwrite {}", SEEDS[1]), SEEDS[1])).unwrap();
      let found = covered.borrow().clone();
      found
    });
    (first.join().unwrap(), second.join().unwrap())
  });
  let covered: BTreeSet<&'static str> = first_covered.union(&second_covered).copied().collect();
  let expected = ["confirmedLoss", "init", "lateSuccess", "rejectedCorrection", "repair", "repair after late write"];
  assert_eq!(covered.into_iter().collect::<Vec<_>>(), expected);
}

fn config(name: &str, seed: &str) -> Config<RunConfig> {
  Config {
    test_name: name.into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: None,
      init: None,
      step: None,
      max_samples: Some(1),
      max_steps: Some(8),
      seed: seed.into(),
    },
  }
}

#[test]
fn rejects_overwrite_mutants() {
  thread::scope(|scope| {
    for mutant in [Mutant::LateSuccessLast, Mutant::AckFirst, Mutant::UnobservedLoss] {
      scope.spawn(move || reject(mutant));
    }
  });
}

/// The `Wire` fields that differ between the model's state and the CLI's.
fn differing(want: &Wire, got: &Wire) -> Vec<&'static str> {
  [
    ("accepted", want.accepted != got.accepted),
    ("late", want.late != got.late),
    ("posts", want.posts != got.posts),
    ("delivery", want.delivery != got.delivery),
    ("run_ok", want.run_ok != got.run_ok),
    ("warning", want.warning != got.warning),
    ("desired", want.desired != got.desired),
  ]
  .into_iter()
  .filter_map(|(field, differs)| differs.then_some(field))
  .collect()
}

/// The unmutated replay of the same seed matches the model at every step, so its trail is the
/// expected state. Each mutant must first diverge at its injection step, on its own fields.
fn reject(mutant: Mutant) {
  let name = format!("{mutant:?}");
  let clean = &seed0_baseline().0;
  let driver = Head { mutant: Some(mutant), ..Head::default() };
  let (injected, observed, trail) =
    (Rc::clone(&driver.injected), Rc::clone(&driver.observed), Rc::clone(&driver.trail));
  let err = run_test(driver, config(&name, SEEDS[0])).expect_err("mutant survived");
  assert!(err.to_string().contains("State invariant failed"), "{name}: {err:#}");
  assert_ne!(injected.get(), 0, "{name} was never injected");
  assert_eq!(observed.get(), injected.get(), "{name} diverged at an unexpected step");
  let trail = trail.borrow();
  let at = injected.get() - 1;
  assert_eq!(trail.len(), at + 1, "{name} replayed past its divergence");
  assert_eq!(trail[..at], clean[..at], "{name} diverged before its injection step");
  let ((action, want), (mutated, got)) = (&clean[at], &trail[at]);
  assert_eq!(action, mutated, "{name} replayed a different action");
  let tail = |wire: &Wire| wire.accepted[wire.accepted.len().saturating_sub(2)..].to_vec();
  let diff = differing(want, got);
  match mutant {
    | Mutant::LateSuccessLast => {
      assert_eq!(*action, "repair");
      assert_eq!(diff, ["accepted"], "{name}");
      assert_eq!(
        (tail(want), tail(got)),
        (vec!["success".into(), "failure".into()], vec!["failure".into(), "success".into()])
      );
    },
    | Mutant::AckFirst => {
      assert_eq!(*action, "repair");
      assert_eq!(diff, ["accepted", "posts", "delivery"], "{name}");
      assert_eq!((want.posts, got.posts, want.delivery.as_str(), got.delivery.as_str()), (1, 0, "Settled", "Idle"));
      assert_eq!((want.accepted.last(), got.accepted.last()), (Some(&"failure".into()), Some(&"success".into())));
    },
    | Mutant::UnobservedLoss => {
      assert_eq!(*action, "confirmedLoss");
      assert_eq!(diff, ["accepted", "posts", "delivery", "warning"], "{name}");
      assert_eq!(
        (want.posts, got.posts, want.delivery.as_str(), got.delivery.as_str()),
        (1, 2, "Settled", "Overtakable")
      );
      assert_eq!((want.warning, got.warning), (false, true));
      assert_eq!((want.accepted.last(), got.accepted.last()), (Some(&"success".into()), Some(&"failure".into())));
    },
  }
}

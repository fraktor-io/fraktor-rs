// SPDX-License-Identifier: Apache-2.0
//! Dual-mode (live `quint-connect` + hash-verified `FRAKTOR_MBT_MODE=cache`) replay of
//! `tools/xtask/specs/spec_layout.qnt` against `spec_kind_domain::layout` (#2782, #2846).

use std::{cell::RefCell, collections::BTreeMap, path::Path, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{Map, Value};
use spec_kind_domain::{
  layout::{
    check_layout, has_layout_violation, is_epoch_upgrade, judge_lock_file, judge_lock_row_order, judge_row_addition,
    judge_spec_ratchet, should_evaluate_layout, warns_empty_lock, CrateRole, LockRowOrder, OwningCrateVerdict,
    ReplayTarget, RowAdditionVerdict, SpecRatchetVerdict, SpecSubdir, SpecSuffix,
  },
  Kind,
};

#[path = "spec_kind/itf_cache_replay.rs"]
mod itf_cache_replay;
#[path = "spec_kind/layout_codec.rs"]
mod layout_codec;
use itf_cache_replay::{json_bool, json_str, json_u32, replay_cached_entry, ReplayMode};
use layout_codec::{
  lock_file_label, order_label, owning_label, parse_kind, parse_role, parse_subdir, parse_suffix, parse_target,
  ratchet_label, row_add_label,
};

const SPEC: &str = "specs/spec_layout.qnt";
const NAMED_RUNS: [&str; 5] =
  ["layoutRulesTest", "owningCrateTest", "lockOrderTest", "epochUpgradeTest", "ratchetLifecycleTest"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
  AcceptWrongSubdir,
  AcceptWrongSuffix,
  AcceptBundleMissingSrc,
  RejectKernelImplSiblingBundle,
  AcceptUnsortedLockRow,
  AcceptUnseededRowAdded,
  AcceptTouchedGrandfathered,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StateView {
  subdir_ok:            bool,
  suffix_ok:            bool,
  owning_crate_verdict: String,
  has_violation:        bool,
  should_evaluate:      bool,
  lock_row_order:       String,
  epoch_upgrade:        bool,
  lock_file_verdict:    String,
  warns_empty_lock:     bool,
  row_addition_verdict: String,
  spec_ratchet_verdict: String,
}

impl StateView {
  fn fields(&self) -> BTreeMap<&'static str, String> {
    BTreeMap::from([
      ("subdirOk", self.subdir_ok.to_string()),
      ("suffixOk", self.suffix_ok.to_string()),
      ("owningCrateVerdict", self.owning_crate_verdict.clone()),
      ("hasViolation", self.has_violation.to_string()),
      ("shouldEvaluate", self.should_evaluate.to_string()),
      ("lockRowOrder", self.lock_row_order.clone()),
      ("epochUpgrade", self.epoch_upgrade.to_string()),
      ("lockFileVerdict", self.lock_file_verdict.clone()),
      ("warnsEmptyLock", self.warns_empty_lock.to_string()),
      ("rowAdditionVerdict", self.row_addition_verdict.clone()),
      ("specRatchetVerdict", self.spec_ratchet_verdict.clone()),
    ])
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observation {
  event: String,
  view:  StateView,
}

struct Replay {
  mutant:              Option<Mutant>,
  kind:                Kind,
  subdir:              SpecSubdir,
  suffix:              SpecSuffix,
  role:                CrateRole,
  has_sibling_kernel:  bool,
  matches_bundle_src:  bool,
  replay_target:       ReplayTarget,
  force_check:         bool,
  has_lock:            bool,
  base_has_lock:       bool,
  here_lock_empty:     bool,
  base_epoch:          u32,
  here_epoch:          u32,
  already_seen:        bool,
  less_than_prev:      bool,
  in_base_lock:        bool,
  in_here_lock:        bool,
  existed_in_base:     bool,
  matched_in_base:     bool,
  modified_since_base: bool,
  log:                 Rc<RefCell<Vec<Observation>>>,
}

impl Replay {
  fn initial(mutant: Option<Mutant>) -> (Self, Rc<RefCell<Vec<Observation>>>) {
    let log = Rc::new(RefCell::new(Vec::new()));
    let driver = Self {
      mutant,
      kind: Kind::Interface,
      subdir: SpecSubdir::Interface,
      suffix: SpecSuffix::Contract,
      role: CrateRole::Kernel,
      has_sibling_kernel: false,
      matches_bundle_src: false,
      replay_target: ReplayTarget::SameCrate,
      force_check: true,
      has_lock: true,
      base_has_lock: true,
      here_lock_empty: false,
      base_epoch: 2,
      here_epoch: 2,
      already_seen: false,
      less_than_prev: false,
      in_base_lock: false,
      in_here_lock: false,
      existed_in_base: true,
      matched_in_base: false,
      modified_since_base: false,
      log: Rc::clone(&log),
    };
    (driver, log)
  }

  fn reset(&mut self) {
    *self = Self { log: Rc::clone(&self.log), ..Self::initial(self.mutant).0 };
  }

  fn view(&self) -> StateView {
    let mut check = check_layout(
      self.kind,
      self.subdir,
      self.suffix,
      self.role,
      self.has_sibling_kernel,
      self.matches_bundle_src,
      self.replay_target,
    );
    match self.mutant {
      | Some(Mutant::AcceptWrongSubdir) => check.subdir_ok = true,
      | Some(Mutant::AcceptWrongSuffix) => check.suffix_ok = true,
      | Some(Mutant::AcceptBundleMissingSrc) if check.owning_crate == OwningCrateVerdict::BundleMissingSrcModule => {
        check.owning_crate = OwningCrateVerdict::Allowed;
      },
      | Some(Mutant::RejectKernelImplSiblingBundle)
        if self.role == CrateRole::Kernel
          && self.kind == Kind::Impl
          && self.replay_target == ReplayTarget::SiblingBundle =>
      {
        check.owning_crate = OwningCrateVerdict::ReplayTargetsOtherCrate;
      },
      | _ => {},
    }
    let viol = has_layout_violation(check);
    let mut order = judge_lock_row_order(self.already_seen, self.less_than_prev);
    if self.mutant == Some(Mutant::AcceptUnsortedLockRow) && order == LockRowOrder::Unsorted {
      order = LockRowOrder::Ok;
    }
    let up = is_epoch_upgrade(self.base_epoch, self.here_epoch);
    let lock_v = judge_lock_file(self.has_lock, self.base_has_lock, self.base_epoch, self.here_epoch);
    let mut row_add = judge_row_addition(
      self.base_has_lock,
      self.in_base_lock,
      self.in_here_lock,
      up,
      self.existed_in_base,
      self.matched_in_base,
    );
    if self.mutant == Some(Mutant::AcceptUnseededRowAdded) && row_add == RowAdditionVerdict::RowAdded {
      row_add = RowAdditionVerdict::Allowed;
    }
    let mut ratchet = judge_spec_ratchet(viol, self.in_here_lock, self.modified_since_base);
    if self.mutant == Some(Mutant::AcceptTouchedGrandfathered) && ratchet == SpecRatchetVerdict::Touched {
      ratchet = SpecRatchetVerdict::Grandfathered;
    }

    StateView {
      subdir_ok:            check.subdir_ok,
      suffix_ok:            check.suffix_ok,
      owning_crate_verdict: owning_label(check.owning_crate).to_owned(),
      has_violation:        viol,
      should_evaluate:      should_evaluate_layout(self.force_check, self.has_lock, self.base_has_lock),
      lock_row_order:       order_label(order).to_owned(),
      epoch_upgrade:        up,
      lock_file_verdict:    lock_file_label(lock_v).to_owned(),
      warns_empty_lock:     warns_empty_lock(self.has_lock, self.here_lock_empty),
      row_addition_verdict: row_add_label(row_add).to_owned(),
      spec_ratchet_verdict: ratchet_label(ratchet).to_owned(),
    }
  }

  fn apply_json_step(&mut self, tag: &str, obj: &Map<String, Value>) -> std::result::Result<StateView, String> {
    match tag {
      | "Started" => self.reset(),
      | "EvalLayout" => {
        self.kind = parse_kind(&json_str(obj, "k")?);
        self.subdir = parse_subdir(&json_str(obj, "subdir")?);
        self.suffix = parse_suffix(&json_str(obj, "suffix")?);
        self.role = parse_role(&json_str(obj, "role")?);
        self.has_sibling_kernel = json_bool(obj, "siblingKernel")?;
        self.matches_bundle_src = json_bool(obj, "matchesSrc")?;
        self.replay_target = parse_target(&json_str(obj, "target")?);
      },
      | "EvalLockOrder" => {
        self.already_seen = json_bool(obj, "seen")?;
        self.less_than_prev = json_bool(obj, "less")?;
      },
      | "EvalLockFile" => {
        self.force_check = json_bool(obj, "force")?;
        self.has_lock = json_bool(obj, "hasL")?;
        self.base_has_lock = json_bool(obj, "baseHasL")?;
        self.here_lock_empty = json_bool(obj, "emptyL")?;
        self.base_epoch = json_u32(obj, "baseEp")?;
        self.here_epoch = json_u32(obj, "hereEp")?;
      },
      | "EvalRowAdd" => {
        self.base_has_lock = json_bool(obj, "baseHasL")?;
        self.in_base_lock = json_bool(obj, "inBase")?;
        self.in_here_lock = json_bool(obj, "inHere")?;
        self.base_epoch = json_u32(obj, "baseEp")?;
        self.here_epoch = json_u32(obj, "hereEp")?;
        self.existed_in_base = json_bool(obj, "existed")?;
        self.matched_in_base = json_bool(obj, "matched")?;
      },
      | "EvalRatchet" => {
        self.in_here_lock = json_bool(obj, "inHere")?;
        self.modified_since_base = json_bool(obj, "modified")?;
      },
      | other => return Err(format!("unknown spec_layout event `{other}`")),
    }
    let view = self.view();
    self.log.borrow_mut().push(Observation { event: tag.to_owned(), view: view.clone() });
    Ok(view)
  }
}

impl State<Replay> for StateView {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view())
  }
}

impl Driver for Replay {
  type State = StateView;

  fn config() -> quint_connect::Config {
    quint_connect::Config { nondet: &["event"], ..Default::default() }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    let pick = |name: &str| step.nondet_picks.get(name).unwrap_or_else(|| panic!("event missing `{name}`")).clone();
    match step.action_taken.as_str() {
      | "Started" => self.reset(),
      | "EvalLayout" => {
        self.kind = parse_kind(&String::deserialize(pick("k"))?);
        self.subdir = parse_subdir(&String::deserialize(pick("subdir"))?);
        self.suffix = parse_suffix(&String::deserialize(pick("suffix"))?);
        self.role = parse_role(&String::deserialize(pick("role"))?);
        self.has_sibling_kernel = bool::deserialize(pick("siblingKernel"))?;
        self.matches_bundle_src = bool::deserialize(pick("matchesSrc"))?;
        self.replay_target = parse_target(&String::deserialize(pick("target"))?);
      },
      | "EvalLockOrder" => {
        self.already_seen = bool::deserialize(pick("seen"))?;
        self.less_than_prev = bool::deserialize(pick("less"))?;
      },
      | "EvalLockFile" => {
        self.force_check = bool::deserialize(pick("force"))?;
        self.has_lock = bool::deserialize(pick("hasL"))?;
        self.base_has_lock = bool::deserialize(pick("baseHasL"))?;
        self.here_lock_empty = bool::deserialize(pick("emptyL"))?;
        self.base_epoch = u32::deserialize(pick("baseEp"))?;
        self.here_epoch = u32::deserialize(pick("hereEp"))?;
      },
      | "EvalRowAdd" => {
        self.base_has_lock = bool::deserialize(pick("baseHasL"))?;
        self.in_base_lock = bool::deserialize(pick("inBase"))?;
        self.in_here_lock = bool::deserialize(pick("inHere"))?;
        self.base_epoch = u32::deserialize(pick("baseEp"))?;
        self.here_epoch = u32::deserialize(pick("hereEp"))?;
        self.existed_in_base = bool::deserialize(pick("existed"))?;
        self.matched_in_base = bool::deserialize(pick("matched"))?;
      },
      | "EvalRatchet" => {
        self.in_here_lock = bool::deserialize(pick("inHere"))?;
        self.modified_since_base = bool::deserialize(pick("modified"))?;
      },
      | other => panic!("unknown spec_layout event `{other}`"),
    }
    let view = self.view();
    self.log.borrow_mut().push(Observation { event: step.action_taken.clone(), view });
    Ok(())
  }
}

fn replay_named(run: &str, mutant: Option<Mutant>) -> (std::result::Result<(), String>, Vec<Observation>) {
  let (mut driver, log) = Replay::initial(mutant);
  let res = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      replay_cached_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &format!("spec_layout/{run}"), |tag, obj| {
        driver.apply_json_step(tag, obj)
      })
    },
    | ReplayMode::Live => run_test(driver, Config {
      test_name:  format!("spec_layout {run} {mutant:?}"),
      gen_config: TestConfig {
        spec:        SPEC.into(),
        main:        Some("spec_layout".into()),
        test:        run.into(),
        max_samples: Some(1),
        seed:        "0x2846".into(),
      },
    })
    .map_err(|e| format!("{e:#}")),
  };
  let entries = log.borrow().clone();
  (res, entries)
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step:   usize,
  event:  String,
  fields: Vec<(&'static str, String, String)>,
}

fn assert_mutant_divergence(run: &str, mutant: Mutant, expected: Divergence) {
  let (clean_res, clean_log) = replay_named(run, None);
  clean_res.unwrap_or_else(|err| panic!("{run} must pass without mutant: {err}"));
  let (mut_res, mut_log) = replay_named(run, Some(mutant));
  let err = mut_res.expect_err(&format!("{mutant:?} must diverge on {run}"));
  assert!(err.to_ascii_lowercase().contains("state invariant failed"), "{mutant:?} on {run}: {err}");
  let step = mut_log.len() - 1;
  let want = clean_log[step].view.fields();
  let got = mut_log[step].view.fields();
  let diffs: Vec<(&'static str, String, String)> = want
    .into_iter()
    .filter_map(|(k, v)| {
      let actual = got.get(k).cloned().unwrap_or_default();
      (v != actual).then_some((k, v, actual))
    })
    .collect();
  assert_eq!(Divergence { step, event: mut_log[step].event.clone(), fields: diffs }, expected);
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn replays_spec_layout_traces() {
  for run in NAMED_RUNS {
    let (res, log) = replay_named(run, None);
    res.unwrap_or_else(|err| panic!("{run} replay failed: {err}"));
    assert!(!log.is_empty(), "{run} produced zero steps");
  }
  let (mut driver, log) = Replay::initial(None);
  let res = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      replay_cached_entry(Path::new(env!("CARGO_MANIFEST_DIR")), "spec_layout/init", |tag, obj| {
        driver.apply_json_step(tag, obj)
      })
    },
    | ReplayMode::Live => run_test(driver, Config {
      test_name:  "spec_layout random simulation".into(),
      gen_config: RunConfig {
        spec:        SPEC.into(),
        main:        Some("spec_layout".into()),
        init:        Some("init".into()),
        step:        Some("step".into()),
        max_samples: Some(20),
        max_steps:   Some(10),
        seed:        "0x2846".into(),
      },
    })
    .map_err(|e| format!("{e:#}")),
  };
  res.expect("random spec_layout simulation must match spec_kind_domain::layout");
  assert!(log.borrow().len() >= 20, "random simulation must cover at least 20 steps");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_wrong_subdir_diverges() {
  assert_mutant_divergence("layoutRulesTest", Mutant::AcceptWrongSubdir, Divergence {
    step:   1,
    event:  "EvalLayout".into(),
    fields: vec![("subdirOk", "false".into(), "true".into())],
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_wrong_suffix_diverges() {
  assert_mutant_divergence("layoutRulesTest", Mutant::AcceptWrongSuffix, Divergence {
    step:   1,
    event:  "EvalLayout".into(),
    fields: vec![("suffixOk", "false".into(), "true".into())],
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_bundle_missing_src_diverges() {
  assert_mutant_divergence("owningCrateTest", Mutant::AcceptBundleMissingSrc, Divergence {
    step:   2,
    event:  "EvalLayout".into(),
    fields: vec![
      ("hasViolation", "true".into(), "false".into()),
      ("owningCrateVerdict", "bundle_missing_src_module".into(), "allowed".into()),
      ("specRatchetVerdict", "unlisted_violation".into(), "clear".into()),
    ],
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn reject_kernel_impl_sibling_bundle_diverges() {
  assert_mutant_divergence("owningCrateTest", Mutant::RejectKernelImplSiblingBundle, Divergence {
    step:   4,
    event:  "EvalLayout".into(),
    fields: vec![
      ("hasViolation", "false".into(), "true".into()),
      ("owningCrateVerdict", "allowed".into(), "replay_targets_other_crate".into()),
      ("specRatchetVerdict", "clear".into(), "unlisted_violation".into()),
    ],
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_unsorted_lock_row_diverges() {
  assert_mutant_divergence("lockOrderTest", Mutant::AcceptUnsortedLockRow, Divergence {
    step:   2,
    event:  "EvalLockOrder".into(),
    fields: vec![("lockRowOrder", "unsorted".into(), "ok".into())],
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_unseeded_row_added_diverges() {
  assert_mutant_divergence("epochUpgradeTest", Mutant::AcceptUnseededRowAdded, Divergence {
    step:   6,
    event:  "EvalRowAdd".into(),
    fields: vec![("rowAdditionVerdict", "row_added".into(), "allowed".into())],
  });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn accept_touched_grandfathered_diverges() {
  assert_mutant_divergence("ratchetLifecycleTest", Mutant::AcceptTouchedGrandfathered, Divergence {
    step:   4,
    event:  "EvalRatchet".into(),
    fields: vec![("specRatchetVerdict", "touched".into(), "grandfathered".into())],
  });
}

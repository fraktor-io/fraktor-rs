// SPDX-License-Identifier: Apache-2.0
//! The report of `qnt-coverage` as JSON and as text.

use std::{
  collections::{BTreeMap, BTreeSet},
  fmt::Write,
};

use check_domain::qnt_coverage::{coverage_tenths, names_mutant, variant_verdict, VariantVerdict};
use serde::Serialize;

/// Where the actions of a spec were read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ActionSource {
  /// A variable such as `lastAction` whose type is a sum.
  Variable,
  /// `mbt::actionTaken` against the actions that the `any { .. }` blocks offer.
  ActionTaken,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Coverage {
  declared: usize,
  missed:   Vec<String>,
}

impl Coverage {
  /// Compares the declared variants or actions with the seen ones. `name` tells the mutants.
  pub(super) fn new<T: Ord>(
    declared: &BTreeSet<T>,
    seen: &BTreeSet<T>,
    name: impl Fn(&T) -> String,
    label: impl Fn(&T) -> String,
  ) -> Self {
    let mut coverage = Self::default();
    for item in declared {
      match variant_verdict(names_mutant(name(item).as_bytes()), seen.contains(item)) {
        | VariantVerdict::Excluded => {},
        | VariantVerdict::Reached => coverage.declared += 1,
        | VariantVerdict::Missed => {
          coverage.declared += 1;
          coverage.missed.push(label(item));
        },
      }
    }
    coverage
  }
}

/// Percentage with one decimal, or none when there is nothing to measure.
pub(super) fn percent(measured: bool, hit: usize, declared: usize) -> Option<f64> {
  let count = |count: usize| u64::try_from(count).ok();
  coverage_tenths(measured, count(hit)?, count(declared)?).map(|tenths| f64::from(tenths) / 10.0)
}

#[derive(Debug)]
pub(super) struct SpecReport {
  pub(super) spec_path:     String,
  pub(super) trace_count:   usize,
  pub(super) mutant_count:  usize,
  pub(super) states:        Coverage,
  pub(super) action_source: Option<ActionSource>,
  pub(super) actions:       Coverage,
  pub(super) error:         Option<String>,
}

impl SpecReport {
  pub(super) fn new(path: &str, trace_count: usize, mutant_count: usize) -> Self {
    Self {
      spec_path: path.to_owned(),
      trace_count,
      mutant_count,
      states: Coverage::default(),
      action_source: None,
      actions: Coverage::default(),
      error: None,
    }
  }

  /// `crates/actor/kernel/specs/impl/x.qnt` belongs to `crates/actor/kernel`.
  fn owning_crate(&self) -> &str {
    let dir = self.spec_path.rsplit_once('/').map_or(".", |(dir, _)| dir);
    match dir.split_once("/specs") {
      | Some((owner, rest)) if rest.is_empty() || rest.starts_with('/') => owner,
      | _ => dir,
    }
  }
}

/// The counts of a group of specs. Variants and actions count only for specs with a trace, so a
/// spec without one shows in `specs - specs_with_traces` and does not lower a percentage.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub(super) struct Rollup {
  specs:                   usize,
  specs_with_traces:       usize,
  specs_unparsed:          usize,
  trace_count:             usize,
  mutant_trace_count:      usize,
  state_variants_declared: usize,
  state_variants_reached:  usize,
  state_coverage_pct:      Option<f64>,
  actions_declared:        usize,
  actions_fired:           usize,
  action_coverage_pct:     Option<f64>,
}

impl Rollup {
  fn add(&mut self, spec: &SpecReport) {
    self.specs += 1;
    self.specs_unparsed += usize::from(spec.error.is_some());
    self.trace_count += spec.trace_count;
    self.mutant_trace_count += spec.mutant_count;
    if spec.trace_count > 0 {
      self.specs_with_traces += 1;
      self.state_variants_declared += spec.states.declared;
      self.state_variants_reached += spec.states.declared - spec.states.missed.len();
      self.actions_declared += spec.actions.declared;
      self.actions_fired += spec.actions.declared - spec.actions.missed.len();
    }
    let measured = self.specs_with_traces > 0;
    self.state_coverage_pct = percent(measured, self.state_variants_reached, self.state_variants_declared);
    self.action_coverage_pct = percent(measured, self.actions_fired, self.actions_declared);
  }
}

#[derive(Debug, PartialEq, Serialize)]
pub(super) struct CrateRow {
  #[serde(rename = "crate")]
  pub(super) name:   String,
  #[serde(flatten)]
  pub(super) rollup: Rollup,
}

#[derive(Debug, PartialEq, Serialize)]
pub(super) struct SpecRow {
  pub(super) spec_path:                String,
  #[serde(rename = "crate")]
  pub(super) owning_crate:             String,
  pub(super) trace_count:              usize,
  pub(super) mutant_trace_count:       usize,
  pub(super) state_variants_declared:  usize,
  pub(super) state_variants_reached:   usize,
  /// `null` when the spec has no trace or declares no variant.
  pub(super) state_coverage_pct:       Option<f64>,
  pub(super) unreached_state_variants: Vec<String>,
  /// `null` when nothing in the spec or its traces names the actions.
  pub(super) action_source:            Option<ActionSource>,
  pub(super) actions_declared:         usize,
  pub(super) actions_fired:            usize,
  pub(super) action_coverage_pct:      Option<f64>,
  pub(super) unfired_actions:          Vec<String>,
  pub(super) error:                    Option<String>,
}

impl From<SpecReport> for SpecRow {
  fn from(spec: SpecReport) -> Self {
    let owning_crate = spec.owning_crate().to_owned();
    let reached = spec.states.declared - spec.states.missed.len();
    let fired = spec.actions.declared - spec.actions.missed.len();
    let measured = spec.trace_count > 0;
    Self {
      owning_crate,
      trace_count: spec.trace_count,
      mutant_trace_count: spec.mutant_count,
      state_variants_declared: spec.states.declared,
      state_variants_reached: reached,
      state_coverage_pct: percent(measured, reached, spec.states.declared),
      action_source: spec.action_source,
      actions_declared: spec.actions.declared,
      actions_fired: fired,
      action_coverage_pct: percent(measured, fired, spec.actions.declared),
      spec_path: spec.spec_path,
      unreached_state_variants: spec.states.missed,
      unfired_actions: spec.actions.missed,
      error: spec.error,
    }
  }
}

#[derive(Debug, PartialEq, Serialize)]
pub(super) struct WorkspaceReport {
  pub(super) schema_version: u32,
  pub(super) workspace:      Rollup,
  pub(super) crates:         Vec<CrateRow>,
  pub(super) specs:          Vec<SpecRow>,
}

impl WorkspaceReport {
  pub(super) fn new(specs: Vec<SpecReport>) -> Self {
    let mut workspace = Rollup::default();
    let mut crates: BTreeMap<String, Rollup> = BTreeMap::new();
    for spec in &specs {
      workspace.add(spec);
      crates.entry(spec.owning_crate().to_owned()).or_default().add(spec);
    }
    Self {
      schema_version: 1,
      workspace,
      crates: crates.into_iter().map(|(name, rollup)| CrateRow { name, rollup }).collect(),
      specs: specs.into_iter().map(SpecRow::from).collect(),
    }
  }

  pub(super) fn to_text(&self) -> String {
    let mut out =
      format!("{:<34} {:>11} {:>7} {:>20} {:>20}\n", "crate", "specs", "traces", "state variants", "actions");
    for row in &self.crates {
      out.push_str(&rollup_line(&row.name, &row.rollup));
    }
    out.push_str(&rollup_line("workspace", &self.workspace));
    let all = &self.workspace;
    out.push_str("\nspecs: with traces / all; mutant traces are not counted");
    out.push_str(&format_count(all.mutant_trace_count, "skipped"));
    out.push_str(&format_count(all.specs_unparsed, "specs unparsed"));
    out.push_str("\n\n");
    for spec in &self.specs {
      out.push_str(&spec_lines(spec));
    }
    out
  }
}

fn format_count(count: usize, what: &str) -> String {
  format!(", {count} {what}")
}

fn cell(hit: usize, declared: usize, pct: Option<f64>) -> String {
  pct.map_or_else(|| "-".to_owned(), |pct| format!("{hit}/{declared} {pct:>5.1}%"))
}

fn rollup_line(name: &str, rollup: &Rollup) -> String {
  let specs = format!("{}/{}", rollup.specs_with_traces, rollup.specs);
  let states = cell(rollup.state_variants_reached, rollup.state_variants_declared, rollup.state_coverage_pct);
  let actions = cell(rollup.actions_fired, rollup.actions_declared, rollup.action_coverage_pct);
  format!("{name:<34} {specs:>11} {:>7} {states:>20} {actions:>20}\n", rollup.trace_count)
}

/// The misses of one spec, or nothing when it has none or could not be measured for lack of traces.
fn spec_lines(spec: &SpecRow) -> String {
  let mut lines = String::new();
  let mut line = |what: &str, text: &str| {
    writeln!(lines, "  {what}: {text}").unwrap_or_default();
  };
  if let Some(error) = &spec.error {
    line("unparsed", error);
  }
  if spec.trace_count > 0 && !spec.unreached_state_variants.is_empty() {
    line("unreached states", &spec.unreached_state_variants.join(", "));
  }
  if spec.trace_count > 0 && !spec.unfired_actions.is_empty() {
    line("unfired actions", &spec.unfired_actions.join(", "));
  }
  if lines.is_empty() {
    lines
  } else {
    format!("{}\n{lines}", spec.spec_path)
  }
}

// SPDX-License-Identifier: Apache-2.0
//! The report of `qnt-coverage --pekko-specs` as JSON and as text.

use std::{collections::BTreeMap, fmt::Write};

use check_domain::qnt_coverage::{variant_verdict, VariantVerdict};
use serde::Serialize;

use super::report::percent;

/// The group of the `*Spec` tests for which the ledger names no crate.
const NO_CRATE: &str = "(no crate yet)";

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct CaseRow {
  pub(super) name:       String,
  pub(super) first_line: u32,
  pub(super) last_line:  u32,
}

/// The test cases of one `*Spec`.
#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub(super) enum Cases {
  Read {
    total:     usize,
    covered:   usize,
    uncovered: Vec<CaseRow>,
  },
  /// `ledger-scala-cases` cannot tell the cases of the file.
  Unreadable {
    #[serde(rename = "unreadable")]
    reason: String,
  },
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct PekkoSpecRow {
  pub(super) pekko_spec:          String,
  pub(super) module:              String,
  /// The crate that has the ported test, or `null`.
  #[serde(rename = "crate")]
  pub(super) owning_crate:        Option<String>,
  /// The status of the ported Rust test in the ledger.
  pub(super) status:              String,
  pub(super) cited:               bool,
  /// Whether a spec of version 0.2.x cites it.
  pub(super) cited_by_provenance: bool,
  pub(super) cited_by:            Vec<String>,
  /// `null` without a checkout of Pekko.
  pub(super) cases:               Option<Cases>,
}

impl PekkoSpecRow {
  /// A `*Spec` that is not ported by decision needs no model.
  fn verdict(&self) -> VariantVerdict {
    variant_verdict(self.status == "do_not_port", self.cited)
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum UnmatchedReason {
  /// Several files of the ledger have the name.
  Ambiguous,
  NotInLedger,
}

/// A citation that counts for no `*Spec`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub(super) struct UnmatchedCitation {
  pub(super) spec_path: String,
  pub(super) cited:     String,
  pub(super) reason:    UnmatchedReason,
}

/// The counts of a group of `*Spec` tests. Those with `do_not_port` count only in that field.
#[derive(Debug, Default, PartialEq, Serialize)]
pub(super) struct PekkoRollup {
  pekko_specs:           usize,
  do_not_port:           usize,
  covered:               usize,
  covered_by_provenance: usize,
  uncovered:             usize,
  coverage_pct:          Option<f64>,
  cases:                 usize,
  cases_covered:         usize,
  /// `null` without a checkout of Pekko or without a readable case.
  case_coverage_pct:     Option<f64>,
  case_files_unreadable: usize,
}

impl PekkoRollup {
  fn add(&mut self, row: &PekkoSpecRow) {
    self.pekko_specs += 1;
    match row.verdict() {
      | VariantVerdict::Excluded => {
        self.do_not_port += 1;
        return;
      },
      | VariantVerdict::Reached => self.covered += 1,
      | VariantVerdict::Missed => self.uncovered += 1,
    }
    self.covered_by_provenance += usize::from(row.cited_by_provenance);
    self.coverage_pct = percent(true, self.covered, self.covered + self.uncovered);
    match &row.cases {
      | Some(Cases::Read { total, covered, .. }) => {
        self.cases += total;
        self.cases_covered += covered;
      },
      | Some(Cases::Unreadable { .. }) => self.case_files_unreadable += 1,
      | None => {},
    }
    self.case_coverage_pct = percent(true, self.cases_covered, self.cases);
  }

  fn line(&self, name: &str) -> String {
    let cell = |hit: usize, all: usize, pct: Option<f64>| {
      pct.map_or_else(|| "-".to_owned(), |pct| format!("{hit}/{all} {pct:>5.1}%"))
    };
    let specs = cell(self.covered, self.covered + self.uncovered, self.coverage_pct);
    let cases = cell(self.cases_covered, self.cases, self.case_coverage_pct);
    format!("{name:<34} {specs:>16} {:>10} {:>11} {cases:>18}\n", self.covered_by_provenance, self.do_not_port)
  }
}

#[derive(Debug, PartialEq, Serialize)]
pub(super) struct GroupRow {
  name:   String,
  #[serde(flatten)]
  rollup: PekkoRollup,
}

fn groups<'a>(rows: &'a [PekkoSpecRow], name: impl Fn(&'a PekkoSpecRow) -> &'a str) -> Vec<GroupRow> {
  let mut groups: BTreeMap<&str, PekkoRollup> = BTreeMap::new();
  for row in rows {
    groups.entry(name(row)).or_default().add(row);
  }
  groups.into_iter().map(|(name, rollup)| GroupRow { name: name.to_owned(), rollup }).collect()
}

#[derive(Debug, PartialEq, Serialize)]
pub(super) struct PekkoReport {
  schema_version:      u32,
  /// The `interface` specs whose citations were read.
  interface_specs:     usize,
  /// Whether a checkout of Pekko was there to read the test cases from.
  cases_measured:      bool,
  workspace:           PekkoRollup,
  crates:              Vec<GroupRow>,
  modules:             Vec<GroupRow>,
  pekko_specs:         Vec<PekkoSpecRow>,
  unmatched_citations: Vec<UnmatchedCitation>,
}

impl PekkoReport {
  pub(super) fn new(
    interface_specs: usize,
    cases_measured: bool,
    rows: Vec<PekkoSpecRow>,
    unmatched_citations: Vec<UnmatchedCitation>,
  ) -> Self {
    let mut workspace = PekkoRollup::default();
    rows.iter().for_each(|row| workspace.add(row));
    Self {
      schema_version: 1,
      interface_specs,
      cases_measured,
      workspace,
      crates: groups(&rows, |row| row.owning_crate.as_deref().unwrap_or(NO_CRATE)),
      modules: groups(&rows, |row| &row.module),
      pekko_specs: rows,
      unmatched_citations,
    }
  }

  pub(super) fn to_text(&self) -> String {
    let mut out = String::new();
    for (title, rows) in [("crate", &self.crates), ("Pekko module", &self.modules)] {
      out.push_str(&format!(
        "{title:<34} {:>16} {:>10} {:>11} {:>18}\n",
        "*Spec covered", "by 0.2.x", "do_not_port", "cases covered"
      ));
      rows.iter().for_each(|row| out.push_str(&row.rollup.line(&row.name)));
      out.push_str(&self.workspace.line("workspace"));
      out.push('\n');
    }
    let all = &self.workspace;
    let mut line = |text: String| writeln!(out, "{text}").unwrap_or_default();
    line(format!(
      "{} `*Spec` in the ledger: {} covered, {} uncovered, {} not to be ported; {} `interface` specs read",
      all.pekko_specs, all.covered, all.uncovered, all.do_not_port, self.interface_specs
    ));
    line(
      if self.cases_measured {
        format!("the cases of {} `*Spec` cannot be read and do not count", all.case_files_unreadable)
      } else {
        "cases not measured: no checkout of Pekko (`--pekko-root`)".to_owned()
      },
    );
    line("\nuncovered `*Spec`:".to_owned());
    self.with(VariantVerdict::Missed).for_each(|row| line(format!("  {}", row.pekko_spec)));
    line("\nuncovered cases of covered `*Spec`:".to_owned());
    for row in self.with(VariantVerdict::Reached) {
      if let Some(Cases::Read { total, covered, uncovered }) = &row.cases {
        if !uncovered.is_empty() {
          line(format!("  {} ({covered}/{total})", row.pekko_spec));
        }
        uncovered.iter().for_each(|case| line(format!("    :{}-{} {}", case.first_line, case.last_line, case.name)));
      }
    }
    line("\ncitations that count for no `*Spec`:".to_owned());
    for citation in &self.unmatched_citations {
      let reason = match citation.reason {
        | UnmatchedReason::Ambiguous => "several files have this name",
        | UnmatchedReason::NotInLedger => "not a `*Spec` test of the ledger",
      };
      line(format!("  {}: {} ({reason})", citation.spec_path, citation.cited));
    }
    out
  }

  fn with(&self, verdict: VariantVerdict) -> impl Iterator<Item = &PekkoSpecRow> {
    self.pekko_specs.iter().filter(move |row| row.verdict() == verdict)
  }
}

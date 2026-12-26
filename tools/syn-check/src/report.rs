use std::{collections::BTreeMap, fmt::Write as _, time::Duration};

use serde_json::{Value, json};

use crate::{
  generic_exception_lock,
  layout::Layout,
  parse_failure::ParseFailure,
  rules::{exception_type_name, function_complexity, generic_exception_usage, type_per_file::TYPE_FILE_NAME_ID},
  violation::Violation,
};

/// The warn-first rules, and what their count means.
const DEBT: [(&str, &str); 3] = [
  (generic_exception_lock::EMPTY_ID, "lock has no rows left (#3040)"),
  (exception_type_name::ID, "type definitions under crates/ still end in `Exception` (#3038)"),
  (
    generic_exception_usage::ID,
    "sites under crates/ still use a generic IllegalArgumentException or IllegalStateException (#3040); the string tags of crates/actor/testkit/src/event_filter/cause_hierarchy.rs are exempt",
  ),
];

/// The result of one run.
#[derive(Debug)]
pub struct Report {
  pub layout: Layout,
  /// The ids of the rules that ran.
  pub rules: Vec<&'static str>,
  pub files_checked: usize,
  pub violations: Vec<Violation>,
  pub warnings: Vec<Violation>,
  pub parse_failures: Vec<ParseFailure>,
  pub elapsed: Duration,
}

impl Report {
  /// Whether the run had no errors. Warnings guide fixes without failing the check.
  pub fn is_clean(&self) -> bool {
    self.violations.is_empty() && self.parse_failures.is_empty()
  }

  pub fn to_json(&self) -> Value {
    let violations_by_rule = counts_by_rule(&self.violations);
    let warnings_by_rule = counts_by_rule(&self.warnings);
    json!({
        "tool": "syn-check",
        "version": env!("CARGO_PKG_VERSION"),
        "layout": self.layout.name(),
        "rules": self.rules,
        "clean": self.is_clean(),
        "summary": {
            "files_checked": self.files_checked,
            "violations": self.violations.len(),
            "violations_by_rule": violations_by_rule,
            "warnings": self.warnings.len(),
            "warnings_by_rule": warnings_by_rule,
            "parse_failures": self.parse_failures.len(),
            "elapsed_ms": u64::try_from(self.elapsed.as_millis()).unwrap_or(u64::MAX),
        },
        "violations": self.violations.iter().map(finding_json).collect::<Vec<_>>(),
        "warnings": self.warnings.iter().map(finding_json).collect::<Vec<_>>(),
        "parse_failures": self.parse_failures.iter().map(|failure| json!({
            "path": failure.path.to_string_lossy(),
            "message": failure.message,
        })).collect::<Vec<_>>(),
    })
  }

  /// One line per violation, in the form compilers use.
  pub fn to_text(&self) -> String {
    let mut text = String::new();
    for violation in &self.violations {
      let label = if violation.rule == function_complexity::ID || violation.rule == TYPE_FILE_NAME_ID {
        format!("error[{}]", violation.rule)
      } else {
        violation.rule.clone()
      };
      write_finding(&mut text, violation, &label);
    }
    for warning in &self.warnings {
      write_finding(&mut text, warning, &format!("warning[{}]", warning.rule));
    }
    for failure in &self.parse_failures {
      let _ = writeln!(text, "{}: parse failure: {}", failure.path.display(), failure.message);
    }
    let warnings = counts_by_rule(&self.warnings);
    let warning_counts = if warnings.is_empty() {
      "none".to_string()
    } else {
      warnings.iter().map(|(rule, count)| format!("{rule}={count}")).collect::<Vec<_>>().join(", ")
    };
    let _ = writeln!(text, "warnings by rule: {warning_counts}");
    let _ = writeln!(
      text,
      "{} files, {} violations, {} warnings, {} parse failures, {} ms",
      self.files_checked,
      self.violations.len(),
      self.warnings.len(),
      self.parse_failures.len(),
      self.elapsed.as_millis()
    );
    text
  }

  /// The debt of the warn-first rules for stderr: a count per rule, then one line per finding (#3038, #3040).
  /// `annotate` adds GitHub Actions annotations. Empty when there is no debt.
  ///
  /// All counts come first because GitHub shows only the first ten warning annotations of a step.
  pub fn debt(&self, annotate: bool) -> String {
    let mut text = String::new();
    for (id, what) in DEBT {
      let count = self.warnings.iter().filter(|warning| warning.rule == id).count();
      if count > 0 {
        text.push_str(&format!("warning[{id}]: {count} {what}\n"));
        if annotate {
          text.push_str(&format!("::warning title={id}::{count} {what}\n"));
        }
      }
    }
    for (id, _) in DEBT {
      for warning in self.warnings.iter().filter(|warning| warning.rule == id) {
        let path = warning.path.strip_prefix(".").unwrap_or(&warning.path).display();
        let (line, message) = (warning.position.line, &warning.message);
        text.push_str(&format!("warning[{id}]: {path}:{line}: {message}\n"));
        if annotate {
          let file = annotation_property(&path.to_string());
          text.push_str(&format!("::warning file={file},line={line},title={id}::{message}\n"));
        }
      }
    }
    text
  }
}

/// Escapes a property value of a GitHub Actions workflow command. `%` goes first, so no escape is escaped again.
fn annotation_property(value: &str) -> String {
  value.replace('%', "%25").replace('\r', "%0D").replace('\n', "%0A").replace(':', "%3A").replace(',', "%2C")
}

fn counts_by_rule(findings: &[Violation]) -> BTreeMap<&str, usize> {
  let mut by_rule = BTreeMap::new();
  for finding in findings {
    *by_rule.entry(finding.rule.as_str()).or_insert(0usize) += 1;
  }
  by_rule
}

fn finding_json(finding: &Violation) -> Value {
  json!({
      "rule": finding.rule,
      "path": finding.path.to_string_lossy(),
      "line": finding.position.line,
      "column": finding.position.column,
      "message": finding.message,
      "help": finding.help.as_str(),
  })
}

fn write_finding(text: &mut String, finding: &Violation, label: &str) {
  let _ = writeln!(
    text,
    "{}:{}:{}: {label}: {}",
    finding.path.display(),
    finding.position.line,
    finding.position.column,
    finding.message
  );
  let _ = writeln!(text, "  help: {}", finding.help);
}

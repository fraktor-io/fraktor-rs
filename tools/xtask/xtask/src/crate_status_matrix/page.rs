// SPDX-License-Identifier: Apache-2.0
//! Renders the matrix as Markdown. Both languages share every table, so only words can differ.

use crate_boundary_domain::maturity::{Coverage, Maturity, BETA_EXAMPLES, USABLE_COVERAGE_PERCENT, USABLE_EXAMPLES};

use super::matrix::{Evidence, Matrix};

mod english;
mod japanese;

#[cfg(test)]
#[path = "page_test.rs"]
mod tests;

const TREE: &str = "https://github.com/fraktor-io/fraktor-rs/tree/main";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Language {
  English,
  Japanese,
}

/// The words of one language. Every table has its header here and its rows in `render`.
struct Words {
  /// The title, the language switcher and the text up to the first table.
  opening: &'static str,
  overview_header: [&'static str; 7],
  /// The text between the overview and the table of the levels.
  levels: &'static str,
  levels_header: [&'static str; 3],
  usable: Level,
  beta: Level,
  in_progress: Level,
  domain_only: Level,
  /// The text between the table of the levels and the table of the crates.
  crates: &'static str,
  crates_header: [&'static str; 2],
  /// The text between the table of the crates and the table of the suites.
  suites: &'static str,
  suites_header: [&'static str; 8],
  /// The text between the table of the suites and the table of the examples.
  examples: &'static str,
  examples_header: [&'static str; 2],
  closing: &'static str,
  unassigned: &'static str,
  total: &'static str,
}

struct Level {
  name: &'static str,
  /// `{coverage}` and `{examples}` stand for the thresholds of the level.
  rule: &'static str,
  meaning: &'static str,
}

impl Words {
  fn level(&self, maturity: Maturity) -> &Level {
    match maturity {
      | Maturity::Usable => &self.usable,
      | Maturity::Beta => &self.beta,
      | Maturity::InProgress => &self.in_progress,
      | Maturity::DomainOnly => &self.domain_only,
    }
  }
}

pub(super) fn render(matrix: &Matrix, language: Language) -> String {
  let words = match language {
    | Language::English => &english::WORDS,
    | Language::Japanese => &japanese::WORDS,
  };
  let mut page = String::new();
  for (text, table) in [
    (words.opening, overview(matrix, words)),
    (words.levels, levels(words)),
    (words.crates, crates(matrix, words)),
    (words.suites, suites(matrix, words)),
    (words.examples, examples(matrix, words)),
  ] {
    page.push_str(&format!("{}\n\n{table}\n", text.trim()));
  }
  page.push_str(&format!("{}\n", words.closing.trim()));
  page
}

/// The first column is text and the other columns are aligned as `alignment` says.
fn table<const N: usize>(header: [&str; N], alignment: &str, rows: Vec<[String; N]>) -> String {
  let mut table = format!("| {} |\n|:---|{}\n", header.join(" | "), format!("{alignment}|").repeat(N - 1));
  for row in rows {
    table.push_str(&format!("| {} |\n", row.join(" | ")));
  }
  table
}

fn overview(matrix: &Matrix, words: &Words) -> String {
  let row = |name: String, level: String, evidence: &Evidence| {
    let coverage = evidence.suites.coverage();
    [
      name,
      level,
      format!("{} ({} / {})", percent(coverage), coverage.green, coverage.counted),
      evidence.passing.to_string(),
      format!("{} / {}", evidence.interfaces, evidence.specs),
      evidence.lean_targets.len().to_string(),
      evidence.examples.to_string(),
    ]
  };
  let level = |maturity| format!("{} {}", code(maturity), words.level(maturity).name);
  let mut rows: Vec<_> =
    matrix.groups.iter().map(|group| row(link(&group.name), level(group.maturity), &group.evidence)).collect();
  if matrix.unassigned != Evidence::default() {
    rows.push(row(words.unassigned.to_owned(), "-".to_owned(), &matrix.unassigned));
  }
  rows.push(row(words.total.to_owned(), "-".to_owned(), &matrix.total));
  table(words.overview_header, "---", rows)
}

fn levels(words: &Words) -> String {
  let row = |maturity| {
    let level = words.level(maturity);
    let examples = if maturity == Maturity::Usable { USABLE_EXAMPLES } else { BETA_EXAMPLES };
    let rule = level
      .rule
      .replace("{coverage}", &USABLE_COVERAGE_PERCENT.to_string())
      .replace("{examples}", &examples.to_string());
    [format!("{} {}", code(maturity), level.name), rule, level.meaning.to_owned()]
  };
  let order = [Maturity::Usable, Maturity::Beta, Maturity::InProgress, Maturity::DomainOnly];
  table(words.levels_header, "---", order.map(row).into())
}

fn crates(matrix: &Matrix, words: &Words) -> String {
  let role = |role: &String| format!("`{role}`");
  let rows = matrix.groups.iter().map(|group| {
    let roles: Vec<_> = group.roles.iter().map(role).collect();
    [link(&group.name), roles.join(", ")]
  });
  table(words.crates_header, "---", rows.collect())
}

fn suites(matrix: &Matrix, words: &Words) -> String {
  let row = |name: String, evidence: &Evidence| {
    let suites = evidence.suites;
    let counts = [suites.green, suites.red, suites.unported, suites.not_built, suites.do_not_port];
    let [green, red, unported, not_built, do_not_port] = counts.map(|count| count.to_string());
    [name, green, red, unported, percent(suites.coverage()), not_built, do_not_port, evidence.passing.to_string()]
  };
  let mut rows: Vec<_> = matrix.groups.iter().map(|group| row(link(&group.name), &group.evidence)).collect();
  rows.push(row(words.unassigned.to_owned(), &matrix.unassigned));
  rows.push(row(words.total.to_owned(), &matrix.total));
  table(words.suites_header, "---:", rows)
}

fn examples(matrix: &Matrix, words: &Words) -> String {
  let row =
    |(area, count): (&String, &u32)| [format!("[`{area}`]({TREE}/examples/examples/{area})"), count.to_string()];
  table(words.examples_header, "---:", matrix.areas.iter().map(row).collect())
}

fn code(maturity: Maturity) -> &'static str {
  match maturity {
    | Maturity::Usable => "L3",
    | Maturity::Beta => "L2",
    | Maturity::InProgress | Maturity::DomainOnly => "L1",
  }
}

fn percent(coverage: Coverage) -> String {
  (u64::from(coverage.green) * 100)
    .checked_div(u64::from(coverage.counted))
    .map_or_else(|| "n/a".to_owned(), |percent| format!("{percent}%"))
}

fn link(group: &str) -> String {
  format!("[{group}]({TREE}/crates/{group})")
}

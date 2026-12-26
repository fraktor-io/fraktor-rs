// SPDX-License-Identifier: Apache-2.0
//! Where a spec comes from: the pinned Pekko commit with lines, or fraktor.

use std::{fs, path::Path};

use super::{
  diagnostic::Findings,
  source::{Declaration, Form, Source},
};
use crate::spec_kind::text::has_unapproved_caution;

const BASELINE: &str = "tools/pekko-source/pekko-baseline.env";
const CITE: &str = "write `// Pekko <commit of tools/pekko-source/pekko-baseline.env> <path>:<line>` or \
                    `// fraktor-added: <reason>` directly above it";
const NO_COUNTERPART: &str = "no counterpart.";

/// The commit of Pekko that the repository ports.
pub(super) fn baseline(root: &Path) -> Result<String, String> {
  let text = fs::read_to_string(root.join(BASELINE)).map_err(|err| format!("{BASELINE}: {err}"))?;
  let commit = text.lines().find_map(|line| line.strip_prefix("PEKKO_BASELINE_COMMIT=")).unwrap_or_default().trim();
  if is_commit(commit) {
    Ok(commit.to_owned())
  } else {
    Err(format!("{BASELINE}: no 40-digit `PEKKO_BASELINE_COMMIT`"))
  }
}

fn is_commit(word: &str) -> bool {
  word.len() == 40 && word.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Whether `text` is `<path>:<line>` or `<path>:<line>-<end>`.
fn is_place(text: &str) -> bool {
  let number = |text: &str| text.bytes().all(|byte| byte.is_ascii_digit()).then(|| text.parse::<u32>().ok()).flatten();
  let Some((path, lines)) = text.rsplit_once(':') else { return false };
  let (first, last) = lines.split_once('-').unwrap_or((lines, lines));
  let is_file = path.rsplit('/').next().is_some_and(|name| name.contains('.') && !name.starts_with('.'));
  is_file
    && !path.contains(|character: char| character.is_whitespace() || character == ':')
    && matches!((number(first), number(last)), (Some(first), Some(last)) if first > 0 && first <= last)
}

/// `Pekko <commit> <path>:<line>` after the slashes of a comment.
fn cites_pekko(comment: &str, commit: &str) -> bool {
  let mut words = comment.split(' ');
  words.next() == Some("Pekko")
    && words.next() == Some(commit)
    && words.next().is_some_and(is_place)
    && words.next().is_none()
}

/// The text of a `//` line, without the one space after the slashes.
fn comment(line: &str) -> &str {
  let text = line.trim_start_matches('/');
  text.strip_prefix(' ').unwrap_or(text)
}

/// Checks the comment above every declaration but `import`, and counts the ones from Pekko.
pub(super) fn check_declarations(source: &Source<'_>, commit: &str, found: &mut Findings<'_>) -> usize {
  let mut from_pekko = 0;
  for declaration in source.modules.iter().flat_map(|module| &module.declarations) {
    if declaration.form != Form::Import {
      from_pekko += usize::from(check_declaration(source, declaration, commit, found));
    }
  }
  from_pekko
}

fn check_declaration(source: &Source<'_>, declaration: &Declaration, commit: &str, found: &mut Findings<'_>) -> bool {
  let what = format!("`{} {}`", declaration.word, declaration.name);
  let (mut from_pekko, mut is_added, mut is_broken) = (false, false, false);
  for (line, text) in source.comments_above(declaration.line) {
    let text = comment(text);
    if cites_pekko(text, commit) {
      from_pekko = true;
    } else if text.split(' ').next() == Some("Pekko") && text.split(' ').nth(1).is_some_and(is_hex_word) {
      is_broken = true;
      found.add(line, "provenance", format!("the citation of {what} is not the pinned commit and one place"), CITE);
    } else if let Some(reason) = text.strip_prefix("fraktor-added:") {
      if reason.trim().is_empty() {
        is_broken = true;
        found.add(line, "provenance", format!("`fraktor-added:` of {what} gives no reason"), CITE);
      }
      is_added = true;
    }
  }
  if !(from_pekko || is_added || is_broken) {
    found.add(declaration.line, "provenance", format!("{what} does not say where it comes from"), CITE);
  }
  from_pekko
}

/// A word that is meant as a commit, whatever its length.
fn is_hex_word(word: &str) -> bool {
  word.len() >= 7 && word.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// The value of each `<name>: <value>` line of the header.
fn values<'a>(header: &[(usize, &'a str)], name: &str) -> Vec<(usize, &'a str)> {
  let value = |(line, text): &(usize, &'a str)| {
    let value = comment(text).strip_prefix(name)?.strip_prefix(':')?;
    Some((*line, value.trim()))
  };
  header.iter().filter_map(value).collect()
}

/// Whether the header says that Pekko has nothing like the module.
pub(super) fn has_no_counterpart(source: &Source<'_>) -> bool {
  values(&source.header(), "Pekko").iter().any(|(_, value)| value.starts_with(NO_COUNTERPART))
}

/// Checks the comment at the top of the file: commit, `impl:`, `spec:` and `Differences:`.
pub(super) fn check_header(source: &Source<'_>, text: &str, commit: &str, is_api: bool, found: &mut Findings<'_>) {
  if has_unapproved_caution(text) {
    let line = source.lines.iter().position(|line| line.contains("CAUTION")).unwrap_or(0) + 1;
    let help =
      "state Pekko's behaviour, or cite the approval of the owner behind `CAUTION` as `(YYYY-MM-DD, #<issue>)`";
    found.add(line, "caution", "`CAUTION` without an approval of the owner", help);
  }
  let header = source.header();
  let commits: Vec<(usize, &str)> = header
    .iter()
    .flat_map(|(line, text)| text.split(|character: char| !character.is_ascii_alphanumeric()).map(|word| (*line, word)))
    .filter(|(_, word)| is_commit(word))
    .collect();
  for (line, other) in commits.iter().filter(|(_, word)| *word != commit) {
    let help = format!("cite {commit}, the `PEKKO_BASELINE_COMMIT` of {BASELINE}");
    found.add(*line, "header-provenance", format!("`{other}` is not the pinned commit of Pekko"), help);
  }
  if has_no_counterpart(source) {
    return;
  }
  if commits.is_empty() {
    let help = format!("write `// Pekko {commit}` below the version line");
    found.add(4, "header-provenance", "the header does not cite the pinned commit of Pekko", help);
  }
  check_places(&header, found);
  check_differences(&header, is_api, found);
}

/// `impl:` and `spec:` name places in Pekko. One of them may say that Pekko has none.
fn check_places(header: &[(usize, &str)], found: &mut Findings<'_>) {
  let mut without = 0;
  for name in ["impl", "spec"] {
    let help = format!("write `// {name}: <path>:<line>`, or `// {name}: {NO_COUNTERPART}` when only the other exists");
    let places = values(header, name);
    if places.is_empty() {
      found.add(4, "header-provenance", format!("the header has no `// {name}:` line"), &*help);
    }
    for (line, value) in places {
      if value == NO_COUNTERPART {
        without += 1;
      } else if !value.split(", ").all(is_place) {
        found.add(line, "header-provenance", format!("`{name}:` names no `<path>:<line>`"), &*help);
      }
    }
  }
  if without > 1 {
    let help = "cite the source, or write `// Pekko: no counterpart.` when Pekko has neither";
    found.add(4, "header-provenance", "neither `impl:` nor `spec:` cites a place in Pekko", help);
  }
}

fn check_differences(header: &[(usize, &str)], is_api: bool, found: &mut Findings<'_>) {
  let differences = values(header, "Differences");
  let Some((line, value)) = differences.first() else {
    let help = "write `// Differences: none.`, or what differs and why";
    found.add(4, "header-provenance", "the header has no `// Differences:` line", help);
    return;
  };
  if value.is_empty() {
    found.add(*line, "header-provenance", "`Differences:` says nothing", "write `none.`, or what differs and why");
    return;
  }
  let says_none = differences.iter().all(|(_, value)| matches!(*value, "none" | "none."));
  let has_caution = header.iter().any(|(_, text)| text.contains("CAUTION"));
  if is_api && !says_none && !has_caution {
    let help = "write `// CAUTION (YYYY-MM-DD, #<issue>): <difference>` with the approval of the owner";
    found.add(*line, "caution", "an `interface` spec differs from Pekko without an approved `CAUTION`", help);
  }
}

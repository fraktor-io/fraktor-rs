// SPDX-License-Identifier: Apache-2.0
//! The fixed one-line forms `spec-kind` looks for in a `.qnt` file (docs/design/spec-kind.md,
//! section 4). It resolves no name: a form that is written another way is not found.

use std::collections::BTreeSet;

use crate::goal_complete_gate::approval::is_calendar_day_str;

#[cfg(test)]
#[path = "text_test.rs"]
mod tests;

const DEFINITIONS: [&str; 13] = [
  "pure ",
  "val ",
  "def ",
  "action ",
  "run ",
  "var ",
  "const ",
  "type ",
  "import ",
  "export ",
  "assume ",
  "invariant ",
  "temporal ",
];

struct Module {
  name:        String,
  /// Each definition with all its lines, without the indentation of the first.
  definitions: Vec<String>,
}

/// A `.qnt` file without its comments, cut into modules and definitions.
pub(super) struct QuintText {
  modules: Vec<Module>,
}

/// What `quint-verify/` checks for a spec: a predicate of its main module.
pub(super) struct Registered {
  pub(super) main:      String,
  pub(super) invariant: String,
}

/// Length of a Rust raw string (`r"..."`, `r#"..."#`, `br#"..."#`, `cr#"..."#`) at the start of
/// `tail`.
fn raw_string_len(tail: &str) -> Option<usize> {
  let prefix = if tail.starts_with("br") || tail.starts_with("cr") {
    2
  } else if tail.starts_with('r') {
    1
  } else {
    return None;
  };
  let hashes = tail[prefix..].bytes().take_while(|&byte| byte == b'#').count();
  if tail.as_bytes().get(prefix + hashes) != Some(&b'"') {
    return None;
  }
  let body = prefix + hashes + 1;
  let mut close = String::with_capacity(1 + hashes);
  close.push('"');
  for _ in 0..hashes {
    close.push('#');
  }
  Some(tail[body..].find(&close).map_or(tail.len(), |end| body + end + close.len()))
}

/// Length of a double-quoted string literal (`"..."` with `\"` and `\\` escapes) at the start of
/// `tail`.
fn quoted_string_len(tail: &str) -> usize {
  let mut chars = tail[1..].char_indices();
  while let Some((offset, character)) = chars.next() {
    if character == '\\' {
      chars.next();
    } else if character == '"' {
      return 1 + offset + 1;
    }
  }
  tail.len()
}

/// `text` without `//` and `/* */` comments, preserving string literals and line numbers.
pub(crate) fn without_comments(text: &str) -> String {
  let mut kept = String::with_capacity(text.len());
  let mut rest = text;
  let mut prev_is_word = false;
  while let Some(character) = rest.chars().next() {
    if !prev_is_word {
      if let Some(len) = raw_string_len(rest) {
        kept.push_str(&rest[..len]);
        rest = &rest[len..];
        prev_is_word = false;
        continue;
      }
    }
    if character == '"' {
      let len = quoted_string_len(rest);
      kept.push_str(&rest[..len]);
      rest = &rest[len..];
      prev_is_word = false;
    } else if rest.starts_with("'\"'") || rest.starts_with("'\\\"'") {
      let len = if rest.starts_with("'\"'") { 3 } else { 4 };
      kept.push_str(&rest[..len]);
      rest = &rest[len..];
      prev_is_word = false;
    } else if rest.starts_with("//") {
      rest = &rest[rest.find('\n').unwrap_or(rest.len())..];
      prev_is_word = false;
    } else if rest.starts_with("/*") {
      let len = rest[2..].find("*/").map_or(rest.len(), |end| 2 + end + 2);
      kept.extend(rest[..len].chars().filter(|character| *character == '\n'));
      rest = &rest[len..];
      prev_is_word = false;
    } else {
      let len = character.len_utf8();
      kept.push_str(&rest[..len]);
      rest = &rest[len..];
      prev_is_word = is_word(character);
    }
  }
  kept
}

/// The lines of a spec that say something: no comment, no import, no empty line.
pub(super) fn statements(text: &str) -> Vec<String> {
  let code = without_comments(text);
  let lines = code.lines().map(str::trim).filter(|line| !line.is_empty() && !line.starts_with("import "));
  lines.map(str::to_owned).collect()
}

fn is_word(character: char) -> bool {
  character.is_alphanumeric() || character == '_'
}

pub(crate) fn words(text: &str) -> impl DoubleEndedIterator<Item = &str> {
  text.split(|character| !is_word(character)).filter(|word| !word.is_empty())
}

/// The word `text` begins with, and what follows it.
fn leading_word(text: &str) -> (&str, &str) {
  text.split_at(text.find(|character| !is_word(character)).unwrap_or(text.len()))
}

/// The parts of `text` between these separators, each a whole word or one sign, outside all
/// brackets.
fn split_outside_brackets<'a>(text: &'a str, separators: &[&str]) -> Vec<&'a str> {
  let (mut parts, mut depth, mut start, mut at) = (vec![], 0, 0, 0);
  while let Some(next) = text[at..].chars().next() {
    let word = leading_word(&text[at..]).0;
    let token = if word.is_empty() { &text[at..at + next.len_utf8()] } else { word };
    match token {
      | "(" | "{" | "[" => depth += 1,
      | ")" | "}" | "]" => depth -= 1,
      | _ if depth == 0 && separators.contains(&token) => {
        parts.push(text[start..at].trim());
        start = at + token.len();
      },
      | _ => {},
    }
    at += token.len();
  }
  parts.push(text[start..].trim());
  parts
}

/// The terms that `body` joins with `and`: `a and b`, `and { a, b }` or `all { a, b }`. A body that
/// also joins with a weaker word is one term.
pub(crate) fn conjuncts(body: &str) -> Vec<&str> {
  let body = body.trim();
  if split_outside_brackets(body, &["or", "implies", "iff"]).len() > 1 {
    return vec![body];
  }
  let block = ["and", "all"]
    .iter()
    .find_map(|word| body.strip_prefix(word)?.trim_start().strip_prefix('{')?.trim_end().strip_suffix('}'));
  block.map_or_else(|| split_outside_brackets(body, &["and"]), |block| split_outside_brackets(block, &[","]))
}

/// The names before each `:` of a record type.
fn record_fields(record: &str) -> Vec<&str> {
  let is_path = |at: usize| record[..at].ends_with(':') || record[at + 1..].starts_with(':');
  record
    .match_indices(':')
    .filter(|(at, _)| !is_path(*at))
    .filter_map(|(at, _)| words(&record[..at]).next_back())
    .collect()
}

impl Module {
  fn starting<'a>(&'a self, with: &'a str) -> impl Iterator<Item = &'a str> + 'a {
    self.definitions.iter().filter_map(move |definition| definition.strip_prefix(with))
  }

  fn has(&self, start: &str) -> bool {
    self.starting(start).next().is_some()
  }

  /// What follows the `=` of `<keyword><name>`.
  fn body<'a>(&'a self, keyword: &'a str, name: &str) -> Option<&'a str> {
    self.starting(keyword).find_map(|definition| {
      let (found, rest) = leading_word(definition);
      let (_, body) = rest.split_once('=').filter(|_| found == name)?;
      Some(body.trim())
    })
  }

  fn predicate(&self, name: &str) -> Option<&str> {
    self.body("val ", name).or_else(|| self.body("invariant ", name))
  }

  /// The variables of the type `contract::Contract`.
  fn contract_variables(&self) -> Vec<&str> {
    self.starting("var ").filter_map(|variable| variable.strip_suffix(": contract::Contract")).collect()
  }

  /// A module of rules has no state, and its `contractHolds` uses what it is given.
  fn is_rules(&self) -> bool {
    let uses_its_argument = |definition: &str| {
      let (argument, rest) = leading_word(definition);
      let body = rest.split_once(')').and_then(|(_, rest)| rest.split_once('='));
      body.is_some_and(|(_, body)| words(body).any(|word| word == argument))
    };
    self.name.ends_with("_rules")
      && !["var ", "action ", "run "].iter().any(|start| self.has(start))
      && self.starting("pure def contractHolds(").any(uses_its_argument)
  }

  /// How this module imports `other` of the same file: `.*`, or `as <name>`.
  fn imports_of<'a>(&'a self, other: &'a str) -> impl Iterator<Item = &'a str> + 'a {
    self.starting("import ").filter_map(move |import| {
      let (name, rest) = leading_word(import);
      let rest = if rest.starts_with('(') { rest.split_once(')').map_or("", |(_, rest)| rest) } else { rest };
      (name == other).then(|| rest.trim())
    })
  }
}

impl QuintText {
  pub(super) fn parse(text: &str) -> Self {
    let code = without_comments(text);
    let mut modules: Vec<Module> = vec![];
    let mut open = false;
    for line in code.lines().map(str::trim_end) {
      if let Some(name) = line.strip_prefix("module ").and_then(|rest| rest.strip_suffix(" {")) {
        modules.push(Module { name: name.to_owned(), definitions: vec![] });
        open = true;
        continue;
      }
      open &= !line.starts_with('}');
      let Some(module) = modules.last_mut().filter(|_| open) else { continue };
      let starts = line.strip_prefix("  ").filter(|line| DEFINITIONS.iter().any(|word| line.starts_with(word)));
      if let Some(definition) = starts {
        module.definitions.push(definition.to_owned());
      } else if let Some(last) = module.definitions.last_mut().filter(|_| !line.is_empty()) {
        last.push('\n');
        last.push_str(line);
      }
    }
    Self { modules }
  }

  fn module(&self, name: &str) -> Option<&Module> {
    self.modules.iter().find(|module| module.name == name)
  }

  pub(super) fn has_rules(&self, name: &str) -> bool {
    self.module(name).is_some_and(Module::is_rules)
  }

  /// Whether nothing in the file takes a step.
  pub(super) fn is_library(&self) -> bool {
    !self.modules.iter().any(|module| module.has("action ") || module.has("run "))
  }

  /// The terms of the registered predicate. The main module defines it, or takes it with `.*`.
  fn registered_terms(&self, registered: &Registered) -> Vec<&str> {
    let Some(main) = self.module(&registered.main) else { return vec![] };
    let taken = self.modules.iter().filter(|module| main.imports_of(&module.name).any(|form| form == ".*"));
    let body = std::iter::once(main).chain(taken).find_map(|module| module.predicate(&registered.invariant));
    body.map(conjuncts).unwrap_or_default()
  }

  /// The contract form of a `boundary` spec that takes steps: rules, checked by the registered
  /// predicate.
  pub(super) fn checks_its_contract(&self, registered: Option<&Registered>) -> Result<(), String> {
    if !self.modules.iter().any(Module::is_rules) {
      return Err("has no module `<x>_rules` without state whose `contractHolds` uses what it is given".into());
    }
    let checked = registered.is_some_and(|registered| {
      let named = self
        .module(&registered.main)
        .and_then(|main| main.predicate("contractKept"))
        .is_some_and(is_contract_holds_call);
      self
        .registered_terms(registered)
        .into_iter()
        .any(|term| is_contract_holds_call(term) || (named && term == "contractKept"))
    });
    checked.then_some(()).ok_or_else(|| "its registered invariant does not join `contractHolds(...)`".into())
  }

  /// The rules and the file in the one line `import <x>_rules as contract from "<file>"`.
  pub(super) fn contract_import(&self) -> Option<(&str, &str)> {
    let mut lines = self.modules.iter().flat_map(|module| module.starting("import ")).filter_map(|import| {
      let (rules, file) = import.split_once(" as contract from \"")?;
      Some((rules, file.strip_suffix('"')?))
    });
    lines.next().filter(|_| lines.next().is_none())
  }

  /// The other half of the tie of an `impl` spec: it holds the contract it imports beside its own
  /// state, and quint checks that contract after every step. The result is the variable that holds
  /// it.
  pub(super) fn keeps_its_contract(&self, registered: Option<&Registered>) -> Result<String, String> {
    let mut holders = self
      .modules
      .iter()
      .filter(|module| !module.contract_variables().is_empty() && module.starting("var ").count() > 1);
    let (Some(model), None) = (holders.next(), holders.next()) else {
      return Err("has no single module with a `var <seen>: contract::Contract` beside its own state".into());
    };
    let kept = model.body("invariant ", "contractKept").and_then(|body| body.strip_prefix("contract::contractHolds("));
    let kept = kept.map(|arguments| leading_word(arguments).0);
    let variables = model.contract_variables();
    let Some(seen) = kept.filter(|kept| variables == [*kept]) else {
      return Err(
        "has no line `invariant contractKept = contract::contractHolds(<seen>, ...)` over its variable".into(),
      );
    };
    let main = registered.map_or("", |registered| registered.main.as_str());
    let mut names = vec!["contractKept".to_owned()];
    for module in &self.modules {
      for form in module.imports_of(&model.name).filter(|form| *form != ".*") {
        if module.name != main {
          return Err(format!(
            "module `{}` does not import `{}` with `.*`, and there quint skips `contractKept`",
            module.name, model.name
          ));
        }
        names.extend(form.strip_prefix("as ").map(|alias| format!("{alias}::contractKept")));
      }
    }
    let terms = registered.map(|registered| self.registered_terms(registered)).unwrap_or_default();
    let joined = terms.iter().any(|term| names.iter().any(|name| name == term));
    joined.then(|| seen.to_owned()).ok_or_else(|| "its registered invariant does not join `contractKept`".into())
  }

  /// The tie of an `impl` spec with one state record (`// spec-version: 0.2.x`, #3000): the record
  /// `State` has one field of the type `contract::Contract`, and the registered invariant joins
  /// `contract::contractHolds(state.<field>, ...)`. The result is `state.<field>`.
  pub(super) fn keeps_its_contract_in_the_state(&self, registered: Option<&Registered>) -> Result<String, String> {
    let main = registered.and_then(|registered| self.module(&registered.main));
    let record = main.filter(|main| main.starting("var ").any(|variable| variable == "state: State"));
    let record = record.and_then(|main| main.body("type ", "State")).unwrap_or_default();
    let record = record.strip_prefix('{').and_then(|record| record.strip_suffix('}')).unwrap_or_default();
    let fields = split_outside_brackets(record, &[","]).into_iter().filter_map(|field| field.split_once(':'));
    let mut seen = fields.filter(|(_, of)| of.trim() == "contract::Contract").map(|(name, _)| name.trim());
    let (Some(seen), None) = (seen.next(), seen.next()) else {
      return Err("its registered main module has no `var state: State` with one field of `contract::Contract`".into());
    };
    let is_kept = |term: &str| {
      let call = term.strip_prefix("contract::").filter(|call| is_contract_holds_call(call));
      let state = call.and_then(|call| call.strip_prefix("contractHolds(state."));
      state.is_some_and(|state| leading_word(state).0 == seen)
    };
    let terms = registered.map(|registered| self.registered_terms(registered)).unwrap_or_default();
    let joined = terms.into_iter().any(is_kept);
    joined
      .then(|| format!("state.{seen}"))
      .ok_or_else(|| format!("its registered invariant does not join `contract::contractHolds(state.{seen})`"))
  }

  /// The tie of a proof part (#3212): its registered main module imports the module `model` of its
  /// parent as `<name>`, and its registered invariant joins
  /// `contract::contractHolds(<name>::<seen>, ...)`, where `<seen>` is the contract state of the
  /// parent.
  pub(super) fn keeps_the_contract_of(
    &self,
    model: &str,
    is_parent: impl Fn(&str) -> bool,
    seen: &str,
    registered: Option<&Registered>,
  ) -> Result<(), String> {
    let main = registered.and_then(|registered| self.module(&registered.main));
    let name = main.into_iter().flat_map(|main| main.imports_of(model)).find_map(|form| {
      let (name, file) = form.strip_prefix("as ")?.split_once(" from \"")?;
      is_parent(file.strip_suffix('"')?).then_some(name)
    });
    let name = name.ok_or_else(|| {
      format!("its registered main module has not one line `import {model} as <name> from \"<file of its parent>\"`")
    })?;
    let wanted = format!("contractHolds({name}::{seen}");
    let is_kept = |term: &str| {
      let call = term.strip_prefix("contract::").filter(|call| is_contract_holds_call(call));
      let rest = call.and_then(|call| call.strip_prefix(&wanted)).map(str::trim_start);
      rest.is_some_and(|rest| rest.starts_with([',', ')']))
    };
    let terms = registered.map(|registered| self.registered_terms(registered)).unwrap_or_default();
    let joined = terms.into_iter().any(is_kept);
    joined.then_some(()).ok_or_else(|| format!("its registered invariant does not join `contract::{wanted})`"))
  }

  /// What the spec says can be seen: the fields of the type `Observation` when it has rules with
  /// one, or else every variable, with the fields of a record in place of the variable.
  pub(super) fn state(&self) -> Vec<&str> {
    let fields = |name: &str| {
      let record = self.modules.iter().find_map(|module| module.body("type ", name));
      record.filter(|record| record.starts_with('{')).map(record_fields).unwrap_or_default()
    };
    let observation = fields("Observation");
    if self.modules.iter().any(Module::is_rules) && !observation.is_empty() {
      return observation;
    }
    let mut names = vec![];
    for (name, declared) in
      self.modules.iter().flat_map(|module| module.starting("var ")).filter_map(|variable| variable.split_once(':'))
    {
      let declared = declared.trim();
      let of_record = if declared.starts_with('{') { record_fields(declared) } else { fields(declared) };
      names.extend(if of_record.is_empty() { vec![name] } else { of_record });
    }
    names
  }
}

/// Whether `term` is a single `contractHolds(...)` call whose closing `)` matching the opening `(`
/// terminates the entire term (rejecting disjunctions such as `contractHolds(c) or not(false)`).
pub(crate) fn is_contract_holds_call(term: &str) -> bool {
  let Some(mut rest) = term.trim().strip_prefix("contractHolds(") else {
    return false;
  };
  let mut depth = 1usize;
  while let Some(character) = rest.chars().next() {
    if character == '"' {
      let len = quoted_string_len(rest);
      rest = &rest[len..];
      continue;
    }
    match character {
      | '(' => depth += 1,
      | ')' => {
        depth -= 1;
        if depth == 0 {
          return rest[1..].is_empty();
        }
      },
      | _ => {},
    }
    rest = &rest[character.len_utf8()..];
  }
  false
}

/// Whether the words of a replay contain a state variable, by its own name or in snake case.
pub(super) fn names_state(replay: &BTreeSet<&str>, name: &str) -> bool {
  let mut snake = String::new();
  for character in name.chars() {
    if character.is_ascii_uppercase()
      && snake.ends_with(|last: char| last.is_ascii_lowercase() || last.is_ascii_digit())
    {
      snake.push('_');
    }
    snake.push(character.to_ascii_lowercase());
  }
  replay.contains(name) || replay.contains(snake.as_str())
}

/// Whether the text cites a line of a Pekko source or document, as `<file>:<line>`.
pub(super) fn cites_pekko(text: &str) -> bool {
  [".scala:", ".java:", "reference.conf:", ".md:"].iter().any(|file| {
    text.match_indices(file).any(|(at, _)| text[at + file.len()..].starts_with(|next: char| next.is_ascii_digit()))
  })
}

/// The approvals of the owner that the text cites as `(YYYY-MM-DD, #<issue>)`, each as its day and
/// its issue.
pub(crate) fn approvals(text: &str) -> Vec<(&str, &str)> {
  let is_number = |issue: &str| !issue.is_empty() && issue.bytes().all(|byte| byte.is_ascii_digit());
  let brackets = text.split('(').skip(1).filter_map(|rest| rest.split_once(')'));
  let cited = brackets.filter_map(|(inside, _)| inside.split_once(", #"));
  cited.filter(|(day, issue)| is_calendar_day_str(day) && is_number(issue)).collect()
}

/// Every note that begins with the word `CAUTION`, with its line. It ends at the next one or at the
/// next empty line. A line break counts as a space.
pub(crate) fn caution_notes(text: &str) -> Vec<(usize, String)> {
  let margin = |character: char| character.is_whitespace() || character == '/' || character == '*';
  let mut notes: Vec<(usize, String)> = vec![];
  let mut open = false;
  for (index, line) in text.lines().map(|line| line.trim_matches(margin)).enumerate() {
    open &= !line.is_empty();
    let is_word_of_its_own = |at: &usize| !line[..*at].ends_with(is_word) && leading_word(&line[*at..]).0 == "CAUTION";
    let starts = line.match_indices("CAUTION").map(|(at, _)| at).filter(is_word_of_its_own);
    let bounds: Vec<usize> = starts.chain([line.len()]).collect();
    if let Some((_, note)) = notes.last_mut().filter(|_| open) {
      note.push(' ');
      note.push_str(&line[..bounds[0]]);
    }
    for note in bounds.windows(2) {
      notes.push((index + 1, line[note[0]..note[1]].to_owned()));
      open = true;
    }
  }
  notes
}

/// Whether a `CAUTION` of the text cites no approval.
pub(crate) fn has_unapproved_caution(text: &str) -> bool {
  caution_notes(text).iter().any(|(_, note)| approvals(note).is_empty())
}

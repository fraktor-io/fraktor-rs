// SPDX-License-Identifier: Apache-2.0
//! The modules of a file and the seven sections of its primary module.

use spec_kind_domain::Kind;

use super::{
  diagnostic::Findings,
  source::{ident, is_symbol, Declaration, Form, Module, Source},
};
use crate::spec_kind::text::{conjuncts, is_contract_holds_call};

const SECTIONS: [&str; 7] = [
  "constants",
  "types",
  "state variables",
  "initial state and pure helpers",
  "state transitions",
  "invariants",
  "witness scenarios",
];
const ORDER: &str = "order the module as constants, types, state variables, initial state and pure helpers, state \
                     transitions, invariants, witness scenarios";
const SUFFIXES: [&str; 4] = ["_contract", "_boundary", "_impl", "_rules"];

/// What the file name says about the modules in the file.
pub(super) struct Name<'a> {
  /// The file name without `.qnt`.
  stem:  &'a str,
  /// `<base>_rules`, the one name a further module may have.
  rules: String,
}

impl<'a> Name<'a> {
  pub(super) fn of(path: &'a str) -> Self {
    let file = path.rsplit('/').next().unwrap_or(path);
    let stem = file.strip_suffix(".qnt").unwrap_or(file);
    let base = SUFFIXES.iter().find_map(|suffix| stem.strip_suffix(suffix)).unwrap_or(stem);
    Self { stem, rules: format!("{base}_rules") }
  }
}

fn is_step_form(declaration: &Declaration) -> bool {
  matches!(declaration.form, Form::Var | Form::Action | Form::Run)
}

fn is_camel(name: &str, first_is_upper: bool) -> bool {
  name.starts_with(|first: char| first.is_ascii_alphabetic() && first.is_ascii_uppercase() == first_is_upper)
    && name.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

fn is_upper_snake(name: &str) -> bool {
  name.starts_with(|first: char| first.is_ascii_uppercase())
    && name.bytes().all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
}

/// Whether the declaration says `: <type>` and then `=`, or nothing more.
fn has_type(declaration: &Declaration, name: &str) -> bool {
  let tokens = &declaration.tokens;
  is_symbol(tokens.first(), ":")
    && ident(tokens.get(1)) == Some(name)
    && (tokens.len() == 2 || is_symbol(tokens.get(2), "="))
}

/// The index in [`SECTIONS`] a declaration belongs to.
fn section(declaration: &Declaration) -> Option<usize> {
  match declaration.form {
    | Form::Import | Form::Other => None,
    | Form::PureVal if declaration.name == "initial" => Some(3),
    | Form::PureVal => Some(0),
    | Form::Type => Some(1),
    | Form::Var => Some(2),
    | Form::PureDef => Some(3),
    | Form::Action => Some(4),
    | Form::Val => Some(5),
    | Form::Run => Some(6),
  }
}

/// Checks every module of the file. A proof part needs no state and no scenario of its own, and what
/// it declares follows every rule.
pub(super) fn check(source: &Source<'_>, kind: Kind, name: &Name<'_>, is_part: bool, found: &mut Findings<'_>) {
  let has_steps = source.modules.iter().flat_map(|module| &module.declarations).any(is_step_form);
  let only_rules = source.modules.len() == 1 && source.modules[0].name == name.rules;
  let is_rules_file = kind == Kind::Boundary && (name.stem == name.rules || (only_rules && !has_steps));
  let primary = source
    .modules
    .iter()
    .position(|module| module.name == name.stem || (is_rules_file && module.name == name.rules))
    .unwrap_or_else(|| source.modules.iter().position(|module| module.name != name.rules).unwrap_or(0));
  for (index, module) in source.modules.iter().enumerate() {
    if index == primary {
      let wanted = if is_rules_file && only_rules { &name.rules } else { name.stem };
      if module.name != wanted {
        let message = format!("module `{}` does not have the name of its file", module.name);
        found.add(module.line, "module-name", message, format!("rename it to `{}`", name.stem));
      }
    } else if module.name != name.rules {
      let message = format!("module `{}` is neither the primary module nor `{}`", module.name, name.rules);
      let help = "move it to a file of its own, or merge it into the primary module";
      found.add(module.line, "module-name", message, help);
    }
    if index != primary || is_rules_file {
      without_steps(module, found);
    }
    check_forms(module, source, found);
  }
  let primary = &source.modules[primary];
  check_order(primary, found);
  if is_rules_file {
    check_rules(primary, found);
  } else {
    check_state(primary, is_part, found);
    if !is_part {
      check_scenario(primary, found);
    }
    check_required(primary, found);
    if kind != Kind::Interface {
      check_contract(primary, found);
    }
  }
}

/// A module of rules has no state and takes no step.
fn without_steps(module: &Module, found: &mut Findings<'_>) {
  for declaration in module.declarations.iter().filter(|declaration| is_step_form(declaration)) {
    let message = format!("`{} {}` stands in the rules module `{}`", declaration.word, declaration.name, module.name);
    found.add(declaration.line, "rules-module", message, "keep `var`, `action` and `run` in the primary module");
  }
}

/// The form and the name of each declaration, whatever module it stands in.
fn check_forms(module: &Module, source: &Source<'_>, found: &mut Findings<'_>) {
  for declaration in &module.declarations {
    let Declaration { form, word, name, line, .. } = declaration;
    if declaration.shares {
      let help = "put each declaration on a line of its own, below its provenance";
      found.add(*line, "declaration-form", format!("`{word} {name}` does not begin its line"), help);
    }
    let (is_named, style) = match form {
      | Form::Import => (true, ""),
      | Form::Other => {
        let help = "use `pure val`, `type`, `var`, `pure def`, `action`, `val` or `run`, and put a nested \
                    definition into braces";
        found.add(*line, "declaration-form", format!("`{word} {name}` has no section"), help);
        continue;
      },
      | Form::PureVal => (is_upper_snake(name) || name == "initial", "UPPER_SNAKE_CASE, or `initial`"),
      | Form::Type => (is_camel(name, true), "UpperCamelCase"),
      | Form::Run => (is_camel(name, false) && name.len() > 4 && name.ends_with("Test"), "`<scenarioName>Test`"),
      | Form::Action | Form::Var | Form::Val | Form::PureDef => (is_camel(name, false), "lowerCamelCase"),
    };
    if !is_named {
      found.add(*line, "declaration-name", format!("`{word} {name}` has another style"), format!("use {style}"));
    }
    if *form == Form::Action {
      check_mutant(declaration, source, found);
    }
  }
}

/// A broken action, by its comment or by its name, begins with `bug` or `mutant`.
fn check_mutant(declaration: &Declaration, source: &Source<'_>, found: &mut Findings<'_>) {
  let name = &declaration.name;
  let says_so = source.comments_above(declaration.line).iter().any(|(_, text)| {
    let text = text.to_ascii_lowercase().replace('-', " ");
    text.contains("mutant") || text.contains("negative control")
  });
  let is_named_so =
    ["broken", "buggy"].iter().any(|word| name.starts_with(word)) || name.contains("Mutant") || name.contains("Bug");
  if (says_so || is_named_so) && !name.starts_with("bug") && !name.starts_with("mutant") {
    let message = format!("`action {name}` is a mutant without the prefix");
    found.add(declaration.line, "mutant-name", message, "begin its name with `bug` or `mutant`");
  }
}

fn check_order(module: &Module, found: &mut Findings<'_>) {
  let mut reached: Option<usize> = None;
  for declaration in &module.declarations {
    let what = format!("`{} {}`", declaration.word, declaration.name);
    if declaration.form == Form::Import {
      if reached.is_some() {
        let help = "put every import at the top of the module";
        found.add(declaration.line, "section-order", format!("{what} stands behind a declaration"), help);
      }
      continue;
    }
    let Some(at) = section(declaration) else { continue };
    if let Some(before) = reached.filter(|before| *before > at) {
      let message = format!("{what} belongs to `{}` and stands behind `{}`", SECTIONS[at], SECTIONS[before]);
      found.add(declaration.line, "section-order", message, ORDER);
    }
    reached = reached.max(Some(at));
  }
}

/// One record `State` in `var state`, and at most `var lastAction` beside it. A proof part may leave
/// both out.
fn check_state(module: &Module, is_part: bool, found: &mut Findings<'_>) {
  let record = named(module, Form::Type, "State");
  let is_left_out = is_part && record.is_none();
  if !is_left_out && !record.is_some_and(|record| is_symbol(record.tokens.get(1), "{")) {
    let line = record.map_or(module.line, |record| record.line);
    found.add(line, "state-record", "the module has no record `type State`", "write `type State = { ... }`");
  }
  for variable in module.declarations.iter().filter(|declaration| declaration.form == Form::Var) {
    let is_allowed = [("state", "State"), ("lastAction", "Action")]
      .iter()
      .any(|(name, of)| variable.name == *name && has_type(variable, of) && variable.tokens.len() == 2);
    if !is_allowed {
      let message = format!("`var {}` is neither `state: State` nor `lastAction: Action`", variable.name);
      found.add(variable.line, "state-record", message, "keep the whole state in the record of `var state: State`");
    }
  }
  if !is_part && named(module, Form::Var, "state").is_none() {
    found.add(module.line, "state-record", "the module has no `var state`", "write `var state: State`");
  }
  if let Some(initial) = named(module, Form::PureVal, "initial").filter(|initial| !has_type(initial, "State")) {
    found.add(initial.line, "state-record", "`initial` is no `State`", "write `pure val initial: State = { ... }`");
  }
}

fn named<'a>(module: &'a Module, form: Form, name: &str) -> Option<&'a Declaration> {
  module.declarations.iter().find(|declaration| declaration.form == form && declaration.name == name)
}

fn check_required(module: &Module, found: &mut Findings<'_>) {
  for (form, word, name) in
    [(Form::Action, "action", "init"), (Form::Action, "action", "step"), (Form::Val, "val", "invariant")]
  {
    let declaration = named(module, form, name);
    if !declaration.is_some_and(|declaration| has_type(declaration, "bool")) {
      let line = declaration.map_or(module.line, |declaration| declaration.line);
      let message = format!("the module has no `{word} {name}: bool`");
      found.add(line, "required-declaration", message, format!("write `{word} {name}: bool = ...`"));
    }
  }
}

fn check_scenario(module: &Module, found: &mut Findings<'_>) {
  if !module.declarations.iter().any(|declaration| declaration.form == Form::Run) {
    let help = "write a scenario that shows the behaviour, `run <scenarioName>Test = init.then(...)`";
    found.add(module.line, "required-declaration", "the module has no witness scenario", help);
  }
}

/// What a file of rules states instead of an invariant of its state.
fn check_rules(module: &Module, found: &mut Findings<'_>) {
  if named(module, Form::PureDef, "contractHolds").is_none() {
    let help = "write `pure def contractHolds(c: Contract): bool = ...`";
    found.add(module.line, "required-declaration", "the rules have no `pure def contractHolds`", help);
  }
}

/// `invariant` joins `contractHolds(...)`, itself or through one `val` of the module.
fn check_contract(module: &Module, found: &mut Findings<'_>) {
  let Some(invariant) = named(module, Form::Val, "invariant") else { return };
  let is_call = |term: &str| {
    is_contract_holds_call(term.rsplit_once("::contractHolds(").map_or(term, |(alias, _)| {
      let is_name = alias.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
      if is_name {
        &term[alias.len() + 2..]
      } else {
        term
      }
    }))
  };
  let terms = terms(invariant);
  let is_joined = terms.iter().any(|term| {
    is_call(term) || named(module, Form::Val, term).is_some_and(|value| self::terms(value).into_iter().any(is_call))
  });
  if !is_joined {
    let help = "join `contractHolds(...)` of the contract to `val invariant` with `and`";
    found.add(invariant.line, "contract", "`val invariant` does not join `contractHolds(...)`", help);
  }
}

fn terms(value: &Declaration) -> Vec<&str> {
  value.code.split_once('=').map(|(_, body)| conjuncts(body)).unwrap_or_default()
}

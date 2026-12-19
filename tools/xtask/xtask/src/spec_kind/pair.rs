// SPDX-License-Identifier: Apache-2.0
//! Reads what each side of a contract pair observes (#1191 condition 2): the state variables of a
//! Quint spec, the variables its registered invariant reads through the `val` and `def` it names,
//! and the fields the `State` of a positive replay compares, by their Quint names. Variables are
//! compared by name, never by type: two specs may give one name (`depthIsBounded`) to different
//! things, and two different variables may share a shape. A form the reader does not follow
//! (`import`, `export`, a definition inside another without braces) is an error, so that it never
//! reads less than Quint does.

use std::collections::{BTreeMap, BTreeSet};

use syn::{Fields, ImplItem, Item, Type};

/// The declarations at the top level of a Quint module.
pub struct Module {
  pub vars: BTreeSet<String>,
  /// Each `val`, `def`, `action`, `run` or `temporal`, with the names its body uses and whether
  /// each comes after `.`: such a name is a field or a call (`sections.bounded()`), never a state
  /// variable, but a call to a definition of the module is followed.
  defs:     BTreeMap<String, Vec<(String, bool)>>,
}

enum Token {
  Name(String),
  /// A string or a number.
  Literal,
  Punct(char),
}

fn tokens(text: &str) -> Vec<Token> {
  let chars: Vec<char> = text.chars().collect();
  let mut out = vec![];
  let mut i = 0;
  while i < chars.len() {
    let c = chars[i];
    let next = chars.get(i + 1).copied();
    if c == '/' && next == Some('/') {
      while i < chars.len() && chars[i] != '\n' {
        i += 1;
      }
    } else if c == '/' && next == Some('*') {
      i += 2;
      while i < chars.len() && !(chars[i] == '*' && chars.get(i + 1) == Some(&'/')) {
        i += 1;
      }
      i += 2;
    } else if c == '"' {
      i += 1;
      while i < chars.len() && chars[i] != '"' {
        i += if chars[i] == '\\' { 2 } else { 1 };
      }
      i += 1;
      out.push(Token::Literal);
    } else if c.is_ascii_alphanumeric() || c == '_' {
      let start = i;
      while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
        i += 1;
      }
      out.push(if c.is_ascii_digit() { Token::Literal } else { Token::Name(chars[start..i].iter().collect()) });
    } else {
      if !c.is_whitespace() {
        out.push(Token::Punct(c));
      }
      i += 1;
    }
  }
  out
}

const DEFINING: [&str; 5] = ["val", "def", "action", "run", "temporal"];
const STARTS: [&str; 11] =
  ["var", "const", "val", "def", "action", "run", "temporal", "type", "import", "export", "pure"];
/// Words after which an expression continues, so a definition there is nested in the one before.
const CONTINUING: [&str; 24] = [
  "if", "else", "and", "or", "implies", "iff", "not", "all", "any", "match", "nondet", "assume", "module", "val",
  "def", "pure", "var", "const", "action", "run", "temporal", "type", "import", "export",
];

/// Whether the token before a declaration word ends the definition before it: a name that is no
/// keyword, a literal, `]`, `}`, a `)` that does not close the condition of an `if`, or the `{`
/// that opens the module. Anything else continues an expression, and the word starts a definition
/// nested in it, which ends nowhere Quint marks.
fn ends_a_definition(before: Option<&Token>, closes_a_condition: bool) -> bool {
  match before {
    | None | Some(Token::Literal | Token::Punct('{' | ']' | '}')) => true,
    | Some(Token::Punct(')')) => !closes_a_condition,
    | Some(Token::Name(word)) => !CONTINUING.contains(&word.as_str()),
    | Some(Token::Punct(_)) => false,
  }
}

/// The module `main` of `text`, the one `quint-verify/` registers.
pub fn module(path: &str, text: &str, main: &str) -> Result<Module, String> {
  let list = tokens(text);
  let open = (0..list.len())
    .find(|&at| {
      matches!(&list[at], Token::Name(word) if word == "module")
        && matches!(list.get(at + 1), Some(Token::Name(name)) if name == main)
        && matches!(list.get(at + 2), Some(Token::Punct('{')))
    })
    .map(|at| at + 3)
    .ok_or_else(|| format!("{path}: no `module {main}`, the module its `quint-verify/` registration names"))?;
  let mut found = Module { vars: BTreeSet::new(), defs: BTreeMap::new() };
  let mut depth = 1;
  let mut current: Option<String> = None;
  // For each open bracket, whether it is the `(` of an `if` condition; and whether the last
  // closing bracket was one.
  let mut brackets: Vec<bool> = vec![];
  let mut closed_a_condition = false;
  let mut i = open;
  while i < list.len() && depth > 0 {
    match &list[i] {
      | Token::Punct(c @ ('{' | '(' | '[')) => {
        depth += 1;
        brackets.push(*c == '(' && matches!(list.get(i.wrapping_sub(1)), Some(Token::Name(word)) if word == "if"));
      },
      | Token::Punct('}' | ')' | ']') => {
        depth -= 1;
        closed_a_condition = brackets.pop().unwrap_or(false);
        i += 1;
        continue;
      },
      | Token::Name(word) if depth == 1 && STARTS.contains(&word.as_str()) => {
        if word == "import" || word == "export" {
          return Err(format!(
            "{path}: uses `{word}`, which spec-kind does not follow; state the pair in one module each"
          ));
        }
        let before = if i == open { None } else { list.get(i - 1) };
        if !ends_a_definition(before, closed_a_condition) {
          return Err(format!(
            "{path}: a `{word}` inside a definition without braces, which spec-kind does not read; wrap the body in `{{ }}`"
          ));
        }
        let keyword = if word == "pure" {
          i += 1;
          &list[i]
        } else {
          &list[i]
        };
        let (Token::Name(keyword), Some(Token::Name(name))) = (keyword, list.get(i + 1)) else {
          return Err(format!("{path}: a declaration without a name"));
        };
        current = None;
        if keyword == "var" {
          found.vars.insert(name.clone());
        } else if DEFINING.contains(&keyword.as_str()) {
          found.defs.insert(name.clone(), vec![]);
          current = Some(name.clone());
        }
        i += 2;
        continue;
      },
      | Token::Name(word) => {
        let after_dot = i > 0 && matches!(list[i - 1], Token::Punct('.'));
        if let Some(names) = current.as_ref().and_then(|owner| found.defs.get_mut(owner)) {
          names.push((word.clone(), after_dot));
        }
      },
      | Token::Literal | Token::Punct(_) => {},
    }
    i += 1;
  }
  Ok(found)
}

/// The state variables a fixture replay compares: the keys of the trace states in its fixture
/// that name a state variable of the spec. A trace state is an object that is an element of an
/// array; the reader does not look inside one.
pub fn fixture_fields(path: &str, text: &str, vars: &BTreeSet<String>) -> Result<BTreeSet<String>, String> {
  fn walk(value: &serde_json::Value, keys: &mut BTreeSet<String>) {
    match value {
      | serde_json::Value::Object(map) => map.values().for_each(|inner| walk(inner, keys)),
      | serde_json::Value::Array(items) => items.iter().for_each(|item| match item {
        | serde_json::Value::Object(state) => keys.extend(state.keys().cloned()),
        | other => walk(other, keys),
      }),
      | _ => {},
    }
  }
  let value: serde_json::Value = serde_json::from_str(text).map_err(|err| format!("{path}: {err}"))?;
  let mut keys = BTreeSet::new();
  walk(&value, &mut keys);
  let fields: BTreeSet<String> = keys.intersection(vars).cloned().collect();
  if fields.is_empty() {
    return Err(format!("{path}: no key of its trace states names a state variable of the spec"));
  }
  Ok(fields)
}

impl Module {
  /// Every name `name` uses outside a definition of the module, through every `val` and `def` it
  /// uses, whether or not the module declares it: a name after `.` is followed when it is a
  /// definition and dropped otherwise.
  pub fn uses(&self, path: &str, name: &str) -> Result<BTreeSet<String>, String> {
    if !self.defs.contains_key(name) {
      return Err(format!("{path}: no definition of the registered invariant `{name}`"));
    }
    let mut used = BTreeSet::new();
    let mut visited = BTreeSet::from([name.to_owned()]);
    let mut pending = vec![name.to_owned()];
    while let Some(next) = pending.pop() {
      for (word, after_dot) in &self.defs[&next] {
        if self.defs.contains_key(word) {
          if visited.insert(word.clone()) {
            pending.push(word.clone());
          }
        } else if !after_dot {
          used.insert(word.clone());
        }
      }
    }
    Ok(used)
  }
}

fn serde_rename(attrs: &[syn::Attribute]) -> Result<Option<String>, String> {
  let mut renamed = None;
  for attr in attrs.iter().filter(|attr| attr.path().is_ident("serde")) {
    attr
      .parse_nested_meta(|meta| {
        if meta.path.is_ident("rename") {
          renamed = Some(meta.value()?.parse::<syn::LitStr>()?.value());
          Ok(())
        } else {
          Err(meta.error("spec-kind reads only `#[serde(rename = \"...\")]` on a compared state"))
        }
      })
      .map_err(|err| err.to_string())?;
  }
  Ok(renamed)
}

fn derives_deserialize(attrs: &[syn::Attribute]) -> bool {
  let mut found = false;
  for attr in attrs.iter().filter(|attr| attr.path().is_ident("derive")) {
    attr
      .parse_nested_meta(|meta| {
        found |= meta.path.segments.last().is_some_and(|segment| segment.ident == "Deserialize");
        Ok(())
      })
      .ok();
  }
  found
}

/// The Quint names of the fields a replay compares: every field of each struct named as
/// `type State` in the source that derives `Deserialize`. A `State` whose `Deserialize` is written
/// by hand delegates to one of those and adds no field of the model.
pub fn compared(path: &str, text: &str) -> Result<BTreeSet<String>, String> {
  let file = syn::parse_file(text).map_err(|err| format!("{path}: {err}"))?;
  let states: BTreeSet<String> = file
    .items
    .iter()
    .filter_map(|item| if let Item::Impl(block) = item { Some(&block.items) } else { None })
    .flatten()
    .filter_map(|item| match item {
      | ImplItem::Type(alias) if alias.ident == "State" => match &alias.ty {
        | Type::Path(ty) => ty.path.segments.last().map(|segment| segment.ident.to_string()),
        | _ => None,
      },
      | _ => None,
    })
    .collect();
  let mut fields = BTreeSet::new();
  for item in &file.items {
    let Item::Struct(state) = item else { continue };
    if !states.contains(&state.ident.to_string()) || !derives_deserialize(&state.attrs) {
      continue;
    }
    if serde_rename(&state.attrs).map_err(|err| format!("{path}: {err}"))?.is_some() {
      return Err(format!("{path}: `{}` renames the state itself", state.ident));
    }
    let Fields::Named(named) = &state.fields else { continue };
    for field in &named.named {
      let ident = field.ident.as_ref().map(ToString::to_string).unwrap_or_default();
      fields.insert(serde_rename(&field.attrs).map_err(|err| format!("{path}: {err}"))?.unwrap_or(ident));
    }
  }
  if fields.is_empty() {
    return Err(format!("{path}: no `type State` names a struct that derives `Deserialize`"));
  }
  Ok(fields)
}

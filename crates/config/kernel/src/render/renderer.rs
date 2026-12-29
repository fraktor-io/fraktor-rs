// SPDX-License-Identifier: Apache-2.0

//! Writer of configuration text that reads back as the rendered tree.
//!
//! `ConfigValue::render_json` is a separate form that peers exchange. It writes an integer outside `i64` range
//! as a string and an infinite number as a word, which do not read back as numbers.

use alloc::{
  string::{String, ToString},
  vec::Vec,
};

use fraktor_config_domain::literal::{NumberRendering, QuoteDecision};

use crate::{
  render::RenderOptions,
  value::{ConcatPart, ConfigObject, ConfigPath, ConfigValue, NonNanF64, Origin, Unresolved},
};

const HIDDEN_ENV_VALUE: &str = "<env variable>";
/// An unquoted key of this name would start a statement (`HOCON.md` "Include syntax").
const INCLUDE: &str = "include";

/// Text under construction, with the depth of the containers that are open.
pub(crate) struct Renderer {
  options: RenderOptions,
  /// Whether a number stays as it was written. A substitution that is still to come may put it into a string.
  keeps_spelling: bool,
  out: String,
  depth: usize,
}

/// Texts that nothing separates, each with its scalar, or without one for whitespace that stands first.
type ScalarRun<'a> = Vec<(String, Option<&'a ConfigValue>)>;

impl Renderer {
  pub(crate) fn render_value(value: &ConfigValue, options: RenderOptions) -> String {
    let mut renderer = Self::new(options, value.is_resolved());
    renderer.write_value(value);
    renderer.out
  }

  pub(crate) fn render_object(object: &ConfigObject, options: RenderOptions) -> String {
    let mut renderer = Self::new(options, object.is_resolved());
    renderer.write_object(object);
    renderer.out
  }

  fn new(options: RenderOptions, is_resolved: bool) -> Self {
    Self { options, keeps_spelling: !is_resolved, out: String::new(), depth: 0 }
  }

  fn write_value(&mut self, value: &ConfigValue) {
    match value {
      | ConfigValue::Object(object) => self.write_object(object),
      | ConfigValue::List(items, _) => self.write_list(items),
      | ConfigValue::Unresolved(Unresolved::Concatenation(parts, _)) => self.write_concatenation(parts),
      // Only a partial resolution leaves a merge here, inside a concatenation, where no syntax expresses it.
      | ConfigValue::Unresolved(unresolved) => unresolved.write_concise(&mut self.out),
      | scalar if self.hides(scalar) => self.write_text(HIDDEN_ENV_VALUE, true),
      | ConfigValue::Null(_) | ConfigValue::Bool(..) | ConfigValue::Int(..) => {
        self.out.push_str(&value.scalar_text().unwrap_or_default());
      },
      | ConfigValue::BigInt(number, _) => {
        self.out.push_str(if self.keeps_spelling { number.source_text() } else { number.as_str() });
      },
      | ConfigValue::Double(number, _) => match number.source_text().filter(|_| self.keeps_spelling) {
        | Some(text) => self.out.push_str(text),
        | None => self.write_number(number),
      },
      | ConfigValue::String(text, _) => {
        let quotes = self.options.json || QuoteDecision::needs_quotes(text.as_bytes());
        self.write_text(text, quotes);
      },
    }
  }

  fn write_number(&mut self, number: &NonNanF64) {
    match NumberRendering::from_bits(number.get().to_bits()) {
      | NumberRendering::PositiveInfinity => self.out.push_str("1e999"),
      | NumberRendering::NegativeInfinity => self.out.push_str("-1e999"),
      | NumberRendering::TwoTo63 => self.out.push_str("9223372036854775808"),
      | NumberRendering::Display => self.out.push_str(&number.to_string()),
    }
  }

  fn write_object(&mut self, object: &ConfigObject) {
    self.out.push('{');
    self.depth += 1;
    let mut first = true;
    for (key, value) in object.sorted_entries() {
      self.write_field(key, value, &mut first);
    }
    self.close(object.is_empty(), '}');
  }

  /// Writes the key once for each layer that waits for resolution, the one that wins last.
  fn write_field(&mut self, key: &str, value: &ConfigValue, first: &mut bool) {
    if let ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) = value {
      for layer in layers.iter().rev() {
        self.write_field(key, layer, first);
      }
      return;
    }
    self.start_item(*first, self.options.json || !self.options.formatted, value.origin());
    *first = false;
    self.write_text(key, self.options.json || key == INCLUDE || QuoteDecision::segment_needs_quotes(key.as_bytes()));
    self.out.push_str(match (self.options.json, self.options.formatted) {
      | (true, true) => " : ",
      | (true, false) => ":",
      | (false, true) if matches!(value, ConfigValue::Object(_)) => " ",
      | (false, _) => "=",
    });
    self.write_value(value);
  }

  /// Writes the elements. One whose layers wait for resolution has no place between brackets, so it goes into an
  /// object with its index as the key, which HOCON appends to the list beside it.
  fn write_list(&mut self, items: &[ConfigValue]) {
    if items.first().is_none_or(is_delayed_merge) {
      self.out.push_str("[]");
    }
    for chunk in items.chunk_by(|left, right| is_delayed_merge(left) == is_delayed_merge(right)) {
      let brackets = if is_delayed_merge(&chunk[0]) { ['{', '}'] } else { ['[', ']'] };
      self.out.push(brackets[0]);
      self.depth += 1;
      for (index, item) in chunk.iter().enumerate() {
        if is_delayed_merge(item) {
          self.write_field(&index.to_string(), item, &mut (index == 0));
        } else {
          self.start_item(index == 0, true, item.origin());
          self.write_value(item);
        }
      }
      self.close(false, brackets[1]);
    }
  }

  fn start_item(&mut self, first: bool, needs_comma: bool, origin: &Origin) {
    if !first && needs_comma {
      self.out.push(',');
    }
    if !self.options.formatted {
      return;
    }
    self.start_line();
    if self.options.origin_comments {
      for line in origin.to_string().split('\n') {
        self.out.push_str(if line.is_empty() { "#" } else { "# " });
        self.out.push_str(line);
        self.start_line();
      }
    }
  }

  fn start_line(&mut self) {
    self.out.push('\n');
    for _ in 0..self.depth {
      self.out.push_str("    ");
    }
  }

  fn close(&mut self, empty: bool, bracket: char) {
    self.depth -= 1;
    if self.options.formatted && !empty {
      self.start_line();
    }
    self.out.push(bracket);
  }

  fn write_text(&mut self, text: &str, quotes: bool) {
    if quotes {
      self.out.push_str(&ConfigPath::quote_string(text));
    } else {
      self.out.push_str(text);
    }
  }

  /// Writes the parts side by side. Whitespace has no meaning next to a list or an object. Before the first part
  /// it is text that a parser would skip, so it is quoted.
  fn write_concatenation(&mut self, parts: &[ConcatPart]) {
    let (mut flat, mut run) = (Vec::new(), ScalarRun::new());
    flatten_parts(parts, &mut flat);
    let mut after_container = None;
    for (gap, value) in flat {
      let is_container = matches!(value, Some(ConfigValue::List(..) | ConfigValue::Object(_)));
      match after_container {
        | Some(true) => {},
        | _ if gap.is_empty() || is_container => {},
        | None => run.push((gap.to_string(), None)),
        | Some(false) => {
          self.write_run(&mut run);
          self.out.push_str(gap);
        },
      }
      let Some(value) = value else {
        continue;
      };
      after_container = Some(is_container);
      if let Some(text) = value.scalar_text() {
        run.push((text, Some(value)));
      } else {
        self.write_run(&mut run);
        self.write_value(value);
      }
    }
    self.write_run(&mut run);
  }

  /// Writes one string for all of the run, since `"a""b"`, or `12` for `1` and `2`, would read back as something
  /// else. A number, a boolean, or null on its own keeps its spelling, which is what it adds to a string.
  fn write_run(&mut self, run: &mut ScalarRun<'_>) {
    let text: String = run.iter().map(|(text, _)| text.as_str()).collect();
    match run.as_slice() {
      | [] => {},
      | parts if parts.iter().any(|(_, value)| value.is_some_and(|value| self.hides(value))) => {
        self.write_text(HIDDEN_ENV_VALUE, true);
      },
      | [(_, Some(value))] if !matches!(value, ConfigValue::String(..)) => self.out.push_str(&text),
      | _ => self.write_text(&text, true),
    }
    run.clear();
  }

  fn hides(&self, value: &ConfigValue) -> bool {
    !self.options.show_env_variable_values && value.origin().is_env_variables()
  }
}

fn is_delayed_merge(value: &ConfigValue) -> bool {
  matches!(value, ConfigValue::Unresolved(Unresolved::DelayedMerge(..)))
}

/// Puts the parts of a concatenation inside another one in its place, after the whitespace before it.
fn flatten_parts<'a>(parts: &'a [ConcatPart], flat: &mut Vec<(&'a str, Option<&'a ConfigValue>)>) {
  for part in parts {
    if let ConfigValue::Unresolved(Unresolved::Concatenation(inner, _)) = part.value() {
      flat.push((part.gap(), None));
      flatten_parts(inner, flat);
    } else {
      flat.push((part.gap(), Some(part.value())));
    }
  }
}

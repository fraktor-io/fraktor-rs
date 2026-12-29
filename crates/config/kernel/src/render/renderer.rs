// SPDX-License-Identifier: Apache-2.0

//! Writer of configuration text that reads back as the rendered tree.
//!
//! `ConfigValue::render_json` is a separate form that peers exchange. It writes an integer outside `i64` range
//! as a string and an infinite number as a word, which do not read back as numbers.

use alloc::{
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::mem::replace;

use fraktor_config_domain::{
  literal::{CopyText, NumberRendering, QuoteDecision, TextPlace},
  resolve::CopyForm,
};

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
  /// The field that is being written, and the place of its value.
  field: Vec<String>,
  place: TextPlace,
}

/// Texts that nothing separates, each with its scalar, or without one for whitespace that stands first.
type ScalarRun<'a> = Vec<(String, Option<&'a ConfigValue>)>;

/// Value whose text stands for another one, with the paths that its text refers to.
type Written<'a> = (&'a ConfigValue, Vec<&'a ConfigPath>);

impl Renderer {
  pub(crate) fn render_value(value: &ConfigValue, options: RenderOptions) -> String {
    let mut renderer = Self::new(options, value.is_resolved());
    let value = renderer.in_place(value, TextPlace::Operand);
    renderer.write_value(value);
    renderer.out
  }

  pub(crate) fn render_object(object: &ConfigObject, options: RenderOptions) -> String {
    let mut renderer = Self::new(options, object.is_resolved());
    renderer.write_object(object);
    renderer.out
  }

  fn new(options: RenderOptions, is_resolved: bool) -> Self {
    Self {
      options,
      keeps_spelling: !is_resolved,
      out: String::new(),
      depth: 0,
      field: Vec::new(),
      place: TextPlace::Lowest,
    }
  }

  fn write_value(&mut self, value: &ConfigValue) {
    match value {
      | ConfigValue::Object(object) => self.write_object(object),
      | ConfigValue::List(items, _) => self.write_list(items),
      | ConfigValue::Unresolved(Unresolved::Concatenation(parts, _)) => self.write_concatenation(parts),
      | ConfigValue::Unresolved(Unresolved::Copied { field, value, reading }) => {
        self.out.push_str(if reading.is_optional_in_text(value.may_be_omitted()) { "${?" } else { "${" });
        self.out.push_str(&field.render());
        self.out.push('}');
      },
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
    let place = self.place;
    self.place = place.entry();
    let mut first = true;
    for (key, value) in object.sorted_entries() {
      self.write_field(key, value, &mut first);
    }
    self.place = place;
    self.close(object.is_empty(), '}');
  }

  fn write_field(&mut self, key: &str, value: &ConfigValue, first: &mut bool) {
    self.field.push(key.to_string());
    self.write_layers(key, value, first);
    self.field.pop();
  }

  /// Writes the key once for each layer that waits for resolution, the one that wins last.
  fn write_layers(&mut self, key: &str, value: &ConfigValue, first: &mut bool) {
    let place = self.place;
    let value = self.in_place(value, place);
    if let ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) = value {
      for (layer, place) in layers_at(layers, place).rev() {
        self.place = place;
        self.write_layers(key, layer, first);
      }
      self.place = place;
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
    let place = replace(&mut self.place, TextPlace::Lowest);
    let items: Vec<_> = items.iter().map(|item| self.in_place(item, TextPlace::Lowest)).collect();
    if items.first().is_none_or(|item| is_delayed_merge(item)) {
      self.out.push_str("[]");
    }
    for chunk in items.chunk_by(|left, right| is_delayed_merge(left) == is_delayed_merge(right)) {
      let brackets = if is_delayed_merge(chunk[0]) { ['{', '}'] } else { ['[', ']'] };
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
    self.place = place;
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
    let place = replace(&mut self.place, TextPlace::Operand);
    let (mut flat, mut run) = (Vec::new(), ScalarRun::new());
    self.flatten_parts(parts, &mut flat);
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
    self.place = place;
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
  /// Puts the parts of a concatenation inside another one in its place, after the whitespace before it.
  fn flatten_parts<'a>(&self, parts: &'a [ConcatPart], flat: &mut Vec<(&'a str, Option<&'a ConfigValue>)>) {
    for part in parts {
      let value = self.in_part(part).0;
      if let ConfigValue::Unresolved(Unresolved::Concatenation(inner, _)) = value {
        flat.push((part.gap(), None));
        self.flatten_parts(inner, flat);
      } else {
        flat.push((part.gap(), Some(value)));
      }
    }
  }

  /// What to write for `value` in `place`.
  fn in_place<'a>(&self, value: &'a ConfigValue, place: TextPlace) -> &'a ConfigValue {
    match value {
      | ConfigValue::Unresolved(Unresolved::Copied { .. } | Unresolved::DelayedMerge(..)) => {
        self.written(value, place).0
      },
      | _ => value,
    }
  }

  /// The text of an operand. An object that leads back to the field cannot stand there. It would be read as a part of
  /// the field, so the reference that it was found with is written again.
  fn in_part<'a>(&self, part: &'a ConcatPart) -> Written<'a> {
    let written = self.written(part.value(), TextPlace::Operand);
    let Some(reference @ ConfigValue::Unresolved(Unresolved::Substitution { path, .. })) = part.reference() else {
      return written;
    };
    let refers_back = matches!(part.value(), ConfigValue::Object(_)) && part.value().leads_to(&self.field);
    match CopyText::decide(TextPlace::Operand, false, !is_free(path.segments(), &self.field), refers_back) {
      | CopyText::Value => written,
      | CopyText::Reference => (reference, vec![path]),
    }
  }

  /// Puts the value in the place of its copy where [`CopyText`] allows it. A copy that is left is written as a reference.
  fn written<'a>(&self, value: &'a ConfigValue, place: TextPlace) -> Written<'a> {
    let paths_in = |values: &mut dyn Iterator<Item = (&'a ConfigValue, TextPlace)>| {
      values.flat_map(|(value, place)| self.written(value, place).1).collect()
    };
    match value {
      | ConfigValue::Object(object) => {
        (value, paths_in(&mut object.entries().values().map(|entry| (entry, place.entry()))))
      },
      | ConfigValue::List(items, _) => (value, paths_in(&mut items.iter().map(|item| (item, TextPlace::Lowest)))),
      | ConfigValue::Unresolved(Unresolved::Substitution { path, .. }) => (value, vec![path]),
      | ConfigValue::Unresolved(Unresolved::Concatenation(parts, _)) => {
        (value, parts.iter().flat_map(|part| self.in_part(part).1).collect())
      },
      | ConfigValue::Unresolved(Unresolved::DelayedMerge(layers, _)) => match layers.as_slice() {
        | [layer] => self.written(layer, place),
        | _ => (value, paths_in(&mut layers_at(layers, place))),
      },
      | ConfigValue::Unresolved(Unresolved::Copied { field, value: copied, .. }) => {
        let (text, paths) = self.written(copied, place);
        let refers_back = paths.iter().any(|path| !is_free(path.segments(), field.segments()));
        match CopyText::decide(place, is_delayed_merge(text), field.segments() == self.field, refers_back) {
          | CopyText::Value => (text, paths),
          | CopyText::Reference => (value, vec![field]),
        }
      },
      | _ => (value, Vec::new()),
    }
  }
}

fn layers_at(layers: &[ConfigValue], place: TextPlace) -> impl DoubleEndedIterator<Item = (&ConfigValue, TextPlace)> {
  layers.iter().enumerate().map(move |(above, layer)| (layer, place.layer(above + 1 == layers.len())))
}

fn is_free(path: &[String], field: &[String]) -> bool {
  CopyForm::is_free_reference(field.starts_with(path), path.starts_with(field))
}

fn is_delayed_merge(value: &ConfigValue) -> bool {
  matches!(value, ConfigValue::Unresolved(Unresolved::DelayedMerge(..)))
}

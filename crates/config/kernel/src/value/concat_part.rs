// SPDX-License-Identifier: Apache-2.0

//! One operand of an unresolved HOCON value concatenation.

use alloc::{boxed::Box, string::String};

use crate::value::{config_value::write_json_string, ConfigValue, Unresolved};

/// Value of an unresolved concatenation together with the unquoted whitespace written before it.
///
/// The gap is kept apart from quoted strings because `HOCON.md` ignores unquoted whitespace between
/// lists or objects, while quoted whitespace there is an error.
#[derive(Debug, Clone, PartialEq)]
pub struct ConcatPart {
  gap: String,
  value: ConfigValue,
  /// The reference that a partial resolution has put `value` in the place of.
  reference: Option<Box<ConfigValue>>,
}

impl ConcatPart {
  pub(crate) fn new(gap: String, value: ConfigValue) -> Self {
    Self { gap, value, reference: None }
  }

  /// This part with the value that a partial resolution has found for it. While that value waits for others, the part
  /// keeps the reference that was written in its place.
  pub(crate) fn evaluated(&self, value: ConfigValue) -> Self {
    let reference = match (&self.reference, &self.value) {
      | _ if value.is_resolved() => None,
      | (Some(reference), _) => Some(reference.clone()),
      | (None, written @ ConfigValue::Unresolved(Unresolved::Substitution { .. })) => Some(Box::new(written.clone())),
      | _ => None,
    };
    Self { gap: self.gap.clone(), value, reference }
  }

  /// The reference that stood in the place of the value.
  pub(crate) fn reference(&self) -> Option<&ConfigValue> {
    self.reference.as_deref()
  }

  /// Returns the unquoted whitespace between the previous part and this one.
  pub fn gap(&self) -> &str {
    &self.gap
  }

  /// Returns the value of this part.
  pub fn value(&self) -> &ConfigValue {
    &self.value
  }

  /// Writes the parts side by side. Whitespace next to a list or an object is left out. Elsewhere it joins the
  /// scalars beside it to one string.
  pub(crate) fn write_concise(parts: &[Self], out: &mut String) {
    let mut run = ScalarRun::default();
    let mut after_container = false;
    for part in parts {
      let is_container = matches!(part.value, ConfigValue::List(..) | ConfigValue::Object(_));
      if !after_container && !is_container && !part.gap.is_empty() {
        run.push(&part.gap, None);
      }
      match part.value.scalar_text() {
        | Some(text) => run.push(&text, Some(&part.value)),
        | None => {
          run.flush(out);
          part.value.write_json(out);
        },
      }
      after_container = is_container;
    }
    run.flush(out);
  }
}

/// Scalars and whitespace that nothing else separates.
#[derive(Default)]
struct ScalarRun<'a> {
  text: String,
  /// The one scalar that makes up the text, which keeps its type.
  single: Option<&'a ConfigValue>,
}

impl<'a> ScalarRun<'a> {
  fn push(&mut self, text: &str, value: Option<&'a ConfigValue>) {
    self.single = if self.text.is_empty() && self.single.is_none() { value } else { None };
    self.text.push_str(text);
  }

  fn flush(&mut self, out: &mut String) {
    match self.single.take() {
      | Some(value) => value.write_json(out),
      | None if self.text.is_empty() => {},
      | None => write_json_string(&self.text, out),
    }
    self.text.clear();
  }
}

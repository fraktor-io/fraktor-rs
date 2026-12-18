// SPDX-License-Identifier: Apache-2.0
//! Keeps the endpoint, the model name, tokens and the sandbox repository out of stored output.
use serde_json::Value;

pub const REDACTED: &str = "[redacted]";

pub struct Secrets(Vec<String>);

impl Secrets {
  /// Every value, plus the host of each URL value, so an endpoint quoted without its scheme is
  /// caught too. Values shorter than four characters and the placeholder key are ignored.
  pub fn new<'a>(values: impl IntoIterator<Item = &'a str>) -> Self {
    let mut secrets = Vec::new();
    for value in values {
      let value = value.trim();
      if value.len() < 4 || value == "unused" {
        continue;
      }
      if let Some((_, rest)) = value.split_once("://") {
        let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
        secrets.push(authority.to_owned());
        secrets.push(authority.split(':').next().unwrap_or_default().to_owned());
      }
      secrets.push(value.trim_end_matches('/').to_owned());
    }
    secrets.retain(|s| s.len() >= 4);
    secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
    secrets.dedup();
    Self(secrets)
  }

  pub fn scrub(&self, value: &mut Value) {
    match value {
      | Value::String(s) => *s = self.scrub_text(s),
      | Value::Array(items) => items.iter_mut().for_each(|v| self.scrub(v)),
      | Value::Object(map) => map.values_mut().for_each(|v| self.scrub(v)),
      | _ => (),
    }
  }

  pub fn scrub_text(&self, text: &str) -> String {
    let mut text = redact_urls(text);
    for secret in &self.0 {
      text = text.replace(secret.as_str(), REDACTED);
    }
    text
  }

  /// Whether any secret is still present.
  pub fn leak(&self, text: &str) -> bool {
    self.0.iter().any(|s| text.contains(s.as_str()))
  }
}

/// Replaces every URL that does not point at github.com.
fn redact_urls(text: &str) -> String {
  let mut out = String::with_capacity(text.len());
  let mut rest = text;
  while let Some(at) = rest.find("http://").into_iter().chain(rest.find("https://")).min() {
    out.push_str(&rest[..at]);
    let url = &rest[at..];
    let len = url.find(|c: char| c.is_whitespace() || "\"'<>()[]{}`".contains(c)).unwrap_or(url.len());
    let host = url[..len].split_once("://").map_or("", |(_, r)| r.split(['/', ':', '?', '#']).next().unwrap_or(""));
    out.push_str(if matches!(host, "github.com" | "www.github.com") { &url[..len] } else { REDACTED });
    rest = &url[len..];
  }
  out.push_str(rest);
  out
}

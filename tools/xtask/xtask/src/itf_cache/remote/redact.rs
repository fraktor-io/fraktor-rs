// SPDX-License-Identifier: Apache-2.0
//! Keeps the address of the bucket and its credentials out of every message (#4112). The logs of
//! CI are public, and `curl` names the host alone, which the masking of a secret URL misses.

use std::net::{IpAddr, SocketAddr};

use super::sigv4::Credentials;

#[cfg(test)]
#[path = "redact_test.rs"]
mod tests;

const ENDPOINT: &str = "<s3-endpoint>";
const CREDENTIAL: &str = "<s3-credential>";

/// What must not appear in a message, each with its replacement. A longer text comes before the
/// ones that it contains.
pub(super) struct Redactor {
  hidden: Vec<(String, &'static str)>,
}

/// The characters of a host name, of an address, and of a port.
fn in_address(c: char) -> bool {
  c.is_ascii_alphanumeric() || "-.:[]%".contains(c)
}

/// `authority` without its port. The colons inside the brackets of an IPv6 address are no port.
fn without_port(authority: &str) -> &str {
  match authority.rsplit_once(':') {
    | Some((host, port)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => host,
    | _ => authority,
  }
}

/// Replaces `hidden` in any letter case, because `curl` and a resolver may spell a host their way.
/// With `whole_words`, a hit inside a longer name stays.
fn replace(text: &str, hidden: &str, replacement: &str, whole_words: bool) -> String {
  let (lower, hidden) = (text.to_ascii_lowercase(), hidden.to_ascii_lowercase());
  let part_of_name = |c: Option<char>| whole_words && c.is_some_and(|c| c.is_ascii_alphanumeric() || c == '-');
  let (mut result, mut copied) = (String::with_capacity(text.len()), 0);
  for (start, _) in lower.match_indices(&hidden) {
    let end = start + hidden.len();
    if part_of_name(lower[..start].chars().next_back()) || part_of_name(lower[end..].chars().next()) {
      continue;
    }
    result.push_str(&text[copied..start]);
    result.push_str(replacement);
    copied = end;
  }
  result.push_str(&text[copied..]);
  result
}

/// Replaces every IP address. The endpoint may be a name, and then `curl` can print what it
/// resolved to.
fn replace_addresses(text: &str) -> String {
  let mut result = String::with_capacity(text.len());
  let mut rest = text;
  while let Some(start) = rest.find(in_address) {
    let (before, tail) = rest.split_at(start);
    let (word, after) = tail.split_at(tail.find(|c| !in_address(c)).unwrap_or(tail.len()));
    // A sentence may end, or a list may go on, right after an address.
    let address = word.trim_end_matches(['.', ':']);
    let bare = address.trim_start_matches('[').trim_end_matches(']');
    let is_address = address.parse::<SocketAddr>().is_ok() || bare.parse::<IpAddr>().is_ok();
    result.push_str(before);
    result.push_str(if is_address { ENDPOINT } else { address });
    result.push_str(&word[address.len()..]);
    rest = after;
  }
  result.push_str(rest);
  result
}

impl Redactor {
  /// For an endpoint `http[s]://<authority>` and the credentials of its bucket.
  pub(super) fn new(endpoint: &str, credentials: &Credentials) -> Self {
    let authority = endpoint.split_once("://").map_or(endpoint, |(_, authority)| authority);
    let host = without_port(authority);
    let mut hidden: Vec<(String, &'static str)> = [endpoint, authority, host, host.trim_matches(['[', ']'])]
      .into_iter()
      .map(|text| (text.to_owned(), ENDPOINT))
      .chain([&credentials.secret_access_key, &credentials.access_key_id].map(|text| (text.clone(), CREDENTIAL)))
      .filter(|(text, _)| !text.is_empty())
      .collect();
    hidden.sort_by_key(|(text, _)| std::cmp::Reverse(text.len()));
    Self { hidden }
  }

  /// `message` without the address of the bucket and without its credentials.
  pub(super) fn redact(&self, message: &str) -> String {
    let named = self.hidden.iter().fold(message.to_owned(), |text, (hidden, replacement)| {
      replace(&text, hidden, replacement, *replacement == ENDPOINT)
    });
    replace_addresses(&named)
  }
}

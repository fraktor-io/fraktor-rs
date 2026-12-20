// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "address_authority_input_test.rs"]
mod tests;

use crate::{corpus::SequenceCodec, shrink::Shrinkable};

/// Authority parts fed across the `Address::from_authority` and host-validation boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AddressAuthorityInput {
  protocol: String,
  host: String,
  user_info: Option<String>,
  port: Option<u16>,
}

impl AddressAuthorityInput {
  /// Creates an authority boundary input from protocol, host, optional user info, and optional port.
  #[must_use]
  pub fn new(
    protocol: impl Into<String>,
    host: impl Into<String>,
    user_info: Option<String>,
    port: Option<u16>,
  ) -> Self {
    Self { protocol: protocol.into(), host: host.into(), user_info, port }
  }

  /// Returns the protocol component.
  #[must_use]
  pub fn protocol(&self) -> &str {
    &self.protocol
  }

  /// Returns the host component.
  #[must_use]
  pub fn host(&self) -> &str {
    &self.host
  }

  /// Returns the optional user-info (system name) component.
  #[must_use]
  pub fn user_info(&self) -> Option<&str> {
    self.user_info.as_deref()
  }

  /// Returns the optional port component.
  #[must_use]
  pub const fn port(&self) -> Option<u16> {
    self.port
  }
}

fn push_unique(out: &mut Vec<AddressAuthorityInput>, candidate: AddressAuthorityInput) {
  if !out.contains(&candidate) {
    out.push(candidate);
  }
}

impl Shrinkable for AddressAuthorityInput {
  fn shrink_candidates(&self) -> Vec<Self> {
    let mut out = Vec::new();
    for protocol in self.protocol.shrink_candidates() {
      push_unique(&mut out, Self::new(protocol, self.host.clone(), self.user_info.clone(), self.port));
    }
    for host in self.host.shrink_candidates() {
      push_unique(&mut out, Self::new(self.protocol.clone(), host, self.user_info.clone(), self.port));
    }
    for user_info in self.user_info.shrink_candidates() {
      push_unique(&mut out, Self::new(self.protocol.clone(), self.host.clone(), user_info, self.port));
    }
    for port in self.port.shrink_candidates() {
      push_unique(&mut out, Self::new(self.protocol.clone(), self.host.clone(), self.user_info.clone(), port));
    }
    out
  }
}

fn encode_optional_str(value: Option<&str>) -> String {
  match value {
    | Some(text) => format!("some:{}", text.to_owned().encode_line()),
    | None => "none".to_owned(),
  }
}

fn decode_optional_str(token: &str) -> Result<Option<String>, String> {
  if token == "none" {
    return Ok(None);
  }
  let Some(encoded) = token.strip_prefix("some:") else {
    return Err(format!("expected `none` or `some:...`, got `{token}`"));
  };
  String::decode_line(encoded).map(Some)
}

fn encode_optional_u16(value: Option<u16>) -> String {
  match value {
    | Some(port) => format!("some:{port}"),
    | None => "none".to_owned(),
  }
}

fn decode_optional_u16(token: &str) -> Result<Option<u16>, String> {
  if token == "none" {
    return Ok(None);
  }
  let Some(raw) = token.strip_prefix("some:") else {
    return Err(format!("expected `none` or `some:<u16>`, got `{token}`"));
  };
  u16::decode_line(raw).map(Some)
}

impl SequenceCodec for AddressAuthorityInput {
  fn encode_line(&self) -> String {
    format!(
      "{} {} {} {}",
      self.protocol.encode_line(),
      self.host.encode_line(),
      encode_optional_str(self.user_info.as_deref()),
      encode_optional_u16(self.port),
    )
  }

  fn decode_line(line: &str) -> Result<Self, String> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    match parts.as_slice() {
      | [protocol, host, user_info, port] => Ok(Self::new(
        String::decode_line(protocol)?,
        String::decode_line(host)?,
        decode_optional_str(user_info)?,
        decode_optional_u16(port)?,
      )),
      | _ => Err(format!("expected 4 whitespace-separated fields, got `{line}`")),
    }
  }
}

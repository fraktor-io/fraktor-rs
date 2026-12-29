// SPDX-License-Identifier: Apache-2.0

//! Translation from the include formats to the resolver port.

use fraktor_config_domain::include::IncludeFormat;
use fraktor_config_port::{IncludeKind, IncludeRequest, SourceSyntax};

/// Builds a resolver request for a target that has already passed the include path policy.
pub fn request_for(includer: &str, target: &str, kind: IncludeKind, required: bool) -> IncludeRequest {
  let (first, second) = IncludeFormat::probes(target.as_bytes());
  IncludeRequest::new(includer, target, kind, required, (syntax(first), second.map(syntax)))
}

fn syntax(format: IncludeFormat) -> SourceSyntax {
  match format {
    | IncludeFormat::Json => SourceSyntax::Json,
    | IncludeFormat::Conf => SourceSyntax::Conf,
  }
}

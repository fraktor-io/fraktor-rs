// SPDX-License-Identifier: Apache-2.0

//! Decisions about `include` statements per `HOCON.md` "Include syntax": which texts `url()` takes.

mod authority_rule;
mod byte_scan;
mod char_scan;
mod ipv6_rule;
mod url_rule;
mod url_verdict;

pub use url_rule::UrlRule;
pub use url_verdict::UrlVerdict;

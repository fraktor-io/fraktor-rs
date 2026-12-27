// SPDX-License-Identifier: Apache-2.0

//! Owned configuration value tree, paths, objects, and source origins.

mod big_int;
mod concat_part;
mod config_object;
mod config_path;
mod config_value;
mod non_nan_f64;
mod origin;
mod unresolved;

pub use big_int::BigInt;
pub use concat_part::ConcatPart;
pub(crate) use config_object::indexed_values;
pub use config_object::ConfigObject;
pub use config_path::ConfigPath;
pub(crate) use config_path::{parse_lookup_segments, render_path_segments};
pub use config_value::ConfigValue;
pub(crate) use config_value::{decode_json_escape, delay_merge};
pub use non_nan_f64::NonNanF64;
pub use origin::Origin;
pub use unresolved::Unresolved;

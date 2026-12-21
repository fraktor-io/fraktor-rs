// SPDX-License-Identifier: Apache-2.0

//! Owned configuration value tree, paths, objects, and source origins.

mod config_object;
mod config_path;
mod config_value;
mod origin;

pub use config_object::ConfigObject;
pub use config_path::ConfigPath;
pub use config_value::ConfigValue;
pub(crate) use config_value::{decode_json_escape, format_double};
pub use origin::Origin;

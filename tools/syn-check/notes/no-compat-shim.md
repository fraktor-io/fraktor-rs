# no-compat-shim (#1078, no legacy lint)

The rule rejects the forms a restructuring leaves at an old path so that callers keep compiling:

- `#[deprecated]` on any item, field, or variant.
- A same-name type alias of a moved type: `pub type Thing = sub::Thing;`. The alias name equals the last path segment, the path has at least two segments, and neither side has generic parameters or arguments.
- A glob re-export: `pub use path::*;`, including one inside a `use` group. Any visibility except private and `pub(self)` counts.

The repository rule is to migrate every caller in the same change and delete the old item (zero backward-compatibility shims). `module-wiring` already rejects a named `pub use` outside the direct parent of a leaf. This rule closes the `pub type`, `#[deprecated]`, and glob forms.

## What it does not flag

- A generic alias such as `pub type Arc<T> = sync::Arc<T>;`. `fraktor-actor-kernel` and `fraktor-stream-kernel` use this form to pick a target-portable `Arc` and `Weak`. It is not a moved type.
- A wrapper `fn`, `const`, or newtype at the old path. Detecting one needs name resolution, which syn does not have, so review still covers it.

## When it landed

The tree had zero matches for all three forms when the rule landed, so it needed no baseline.

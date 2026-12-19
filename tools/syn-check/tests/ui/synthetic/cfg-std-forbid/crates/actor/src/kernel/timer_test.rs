use std::time::Duration;

#[test]
fn ticks() {
    let _ = Duration::from_millis(1);
}

mod timer_mbt_test;
mod timer_support;

#[path = "../kernel/relocated/top.rs"]
mod top;

#[path = "attr/leaf.rs"]
mod attr_leaf;

#[path = "sealed/leaf.rs"]
mod sealed_leaf;

mod helper_named;

#[path = "sealed/broken.rs"]
mod broken;

#[path = "../lib.rs"]
mod again;

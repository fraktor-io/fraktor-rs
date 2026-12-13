use std::time::Duration;

fn helper() -> Duration {
    Duration::from_millis(1)
}

mod ungated_child_test;

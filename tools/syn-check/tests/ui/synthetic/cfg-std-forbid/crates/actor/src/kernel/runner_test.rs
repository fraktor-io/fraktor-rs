mod stage {
    mod replay_mbt_test;

    mod deeper {
        mod nested_mbt_test;
    }

    #[path = "renamed/probe.rs"]
    mod probe;
}

#[path = "moved"]
mod relocated {
    mod leaf;
}

#[path = "relocated/top.rs"]
mod top;

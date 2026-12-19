mod alias {
    #[cfg(test)]
    #[path = "leaf.rs"]
    mod leaf_alias;

    mod leaf;
}

#[cfg(test)]
mod twin {
    mod leaf;
}

#[cfg(not(test))]
mod twin {
    mod leaf;
}

#[cfg(not(test))]
mod twin_rev {
    mod leaf;
}

#[cfg(test)]
mod twin_rev {
    mod leaf;
}

mod generated {
    #[cfg(test)]
    #[path = "leaf.rs"]
    mod leaf_alias;

    declare!();
}

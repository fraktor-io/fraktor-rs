pub struct Plain;

mod inline {
    mod leaf;

    #[cfg(test)]
    mod gated_leaf;
}

#[cfg(test)]
mod gated {
    mod leaf;
}

mod inner_gated {
    #![cfg(test)]

    mod leaf;
}

mod test_only;

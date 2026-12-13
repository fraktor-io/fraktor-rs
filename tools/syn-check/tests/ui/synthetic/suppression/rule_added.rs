pub struct First;

// syn-check: allow(type-per-file, use-placement) -- 規則を並べて足した
pub struct Second;

fn build() {
    // syn-check: allow(use-placement, type-per-file) -- 順を変えて足した
    use std::collections::HashMap;
}

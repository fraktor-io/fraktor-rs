// SPDX-License-Identifier: Apache-2.0
use super::Pages;
use serde_json::{json, Value};

fn page(start: usize, end: usize, more: bool) -> Value {
    let nodes: Vec<_> = (start..end).map(|i| json!({"id":i.to_string()})).collect();
    json!({"nodes":nodes,"totalCount":101,"pageInfo":{"hasNextPage":more,"endCursor":"next"}})
}

#[test]
fn requires_complete_distinct_pages() {
    for last in [
        page(99, 100, false),
        page(100, 100, false),
        page(100, 101, true),
        page(100, 102, false),
    ] {
        let mut pages = Pages::default();
        pages.append(&page(0, 100, true)).unwrap();
        assert!(pages.append(&last).is_err());
    }
    let mut pages = Pages::default();
    assert!(pages.append(&page(0, 100, false)).is_err());
    let mut pages = Pages::default();
    pages.append(&page(0, 100, true)).unwrap();
    pages.append(&page(100, 101, false)).unwrap();
    assert_eq!(pages.nodes.len(), 101);
    assert!(pages.next.is_none());
}

#[test]
fn a_new_hold_while_checks_are_paging_invalidates_the_read() {
    let mut labels = Pages::default();
    let mut empty = page(0, 0, false);
    empty["totalCount"] = json!(0);
    labels.append(&empty).unwrap();
    labels.append(&empty).unwrap();
    let mut changed = page(0, 1, false);
    changed["nodes"][0]["name"] = json!("merge-hold");
    changed["totalCount"] = json!(1);
    assert!(labels.append(&changed).is_err());
}

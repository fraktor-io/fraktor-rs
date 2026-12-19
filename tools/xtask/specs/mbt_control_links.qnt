// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module mbt_control_links {
  // IDs index the entire registry. A positive may link a negative in another layer.
  var controls: List[str]
  var result: str

  pure def sameSpecControl(id: str): bool =
    Set("negative", "another", "foreign").contains(id) and id != "foreign"

  pure def verdict(ids: List[str]): str =
    if (ids.length() == 0) "MISSING_NEGATIVE_CONTROL"
    else if (ids.indices().forall(i => sameSpecControl(ids[i]))) "ok"
    else "INVALID_NEGATIVE_CONTROL_REF"

  action register(ids: List[str]): bool = all {
    controls' = ids,
    result' = verdict(ids),
  }
  action init = register(["negative"])
  action step = {
    nondet ids = Set([], ["negative"], ["negative", "another"], ["absent"],
                     ["positive"], ["negative", "foreign"], ["foreign", "negative"]).oneOf()
    register(ids)
  }

  val safe = and {
    (result == "ok") == (controls.length() > 0 and
      controls.indices().forall(i => not(Set("absent", "positive", "foreign").contains(controls[i])))),
    (result == "MISSING_NEGATIVE_CONTROL") == (controls.length() == 0),
    (result == "INVALID_NEGATIVE_CONTROL_REF") ==
      controls.indices().exists(i => Set("absent", "positive", "foreign").contains(controls[i])),
  }

  run linksTest = init
    .then(register(["negative", "another"]))
    .then(register([]))
    .then(register(["absent"]))
    .then(register(["positive"]))
    .then(register(["negative", "foreign"]))
    .then(register(["foreign", "negative"]))
    .expect(safe)
}

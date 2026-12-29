// spec-kind: interface
// The non-Unix fallback has no upstream Pekko test counterpart.
// Pekko v2.0.0 FileDescriptorMetricSet.scala:35-40. Live counts can
// change between calls. Observe names and result variants, not a ratio
// computed from separate OS samples. Non-Unix platforms lack a reader.
module file_descriptor {
  var names: List[str]
  var unix: List[str]
  var unsupported: List[str]

  action init = all {
    names' = [],
    unix' = [],
    unsupported' = [],
  }

  action gauges = all {
    names' = ["file-descriptors.open", "file-descriptors.max", "file-descriptors.ratio"],
    unix' = [],
    unsupported' = [],
  }

  action read = all {
    names.length() == 3,
    names' = names,
    unix' = ["Open", "Max", "Ratio"],
    unsupported' = ["Unsupported", "Unsupported", "NaN"],
  }

  action step = any { gauges, read }

  val invariant = all {
    names == [] or names == ["file-descriptors.open", "file-descriptors.max", "file-descriptors.ratio"],
    (unix == [] and unsupported == []) or
      (names.length() == 3 and unix == ["Open", "Max", "Ratio"] and unsupported == ["Unsupported", "Unsupported", "NaN"]),
  }

  run publicGaugesTest = init.then(gauges).then(read).then(gauges).then(read).expect(invariant)
}

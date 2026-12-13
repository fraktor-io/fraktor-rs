module
public meta import HeavyQueueGuard
public import CoreTime

@[expose] public section

/-- The remaining units of the UTF-16 iterator. -/
abbrev core.str.iter.EncodeUtf16 := List Aeneas.Std.U16

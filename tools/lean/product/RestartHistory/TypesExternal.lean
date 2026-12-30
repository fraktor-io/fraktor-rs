module
public import CoreTime

@[expose] public section
open Aeneas.Std

/-- The remaining units of the UTF-16 iterator. -/
abbrev core.str.iter.EncodeUtf16 := List Aeneas.Std.U16

/-- The DNS parser observes network-order octets and discards the error payloads. -/
abbrev core.net.ip_addr.Ipv4Addr := Array U8 4#usize
abbrev core.net.ip_addr.Ipv6Addr := Array U8 16#usize
abbrev core.net.parser.AddrParseError := Unit
abbrev core.num.error.ParseIntError := Unit

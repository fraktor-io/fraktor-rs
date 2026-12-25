# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: HOCON duration and memory-size unit queries
  Exact decimal arithmetic and documented unit lookup for durations and memory sizes (#1010).
  @SCN-CUNT-001 @EARS-CUNT-001 @status:forward-draft
  Scenario: Interpret bare numeric values in the family default unit
    Given bare integer and decimal numbers in a configuration
    When get_duration, get_bytes, and list getters read those paths
    Then bare durations default to milliseconds and bare sizes default to bytes
  @SCN-CUNT-002 @EARS-CUNT-002 @status:forward-draft
  Scenario: Read documented lowercase duration units with exact sub-nanosecond truncation
    Given durations with documented lowercase units and fractional values
    When get_duration, get_duration_in, and get_duration_nanos read those paths
    Then each duration converts with exact decimal arithmetic truncated toward zero
  @SCN-CUNT-003 @EARS-CUNT-003 @status:forward-draft
  Scenario: Read power-of-two and power-of-ten memory sizes
    Given memory sizes across byte, binary (1024^k), and decimal (1000^k) units including sizes above u64::MAX
    When get_bytes and get_memory_size read those paths
    Then get_bytes returns exact byte counts for values within u64::MAX while values above u64::MAX succeed through get_memory_size with exact u128 values and unit conversions and fail through get_bytes with a bad-value error
  @SCN-CUNT-004 @EARS-CUNT-004 @status:forward-draft
  Scenario: Reject unknown units, uppercase durations, negative durations, and u64 overflows
    Given invalid unit spellings, uppercase duration units, negative durations, and sizes exceeding u64::MAX
    When get_duration and get_bytes read those paths
    Then each invalid or out-of-range value fails with a bad-value error

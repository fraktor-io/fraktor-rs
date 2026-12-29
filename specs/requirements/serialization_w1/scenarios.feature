# SPDX-License-Identifier: Apache-2.0
# language: en
Feature: Creation of the serialization extension and default byte array bindings

  @SCN-SER-001 @EARS-SER-001 @status:reverse-draft
  Scenario: A different instance requests the same identifier
    Given separate factories are configured that return the same identifier
    When the system is started
    Then a failure indicating the duplicate identifier is returned

  @SCN-SER-002 @EARS-SER-001 @status:reverse-draft
  Scenario: Register the same instance under aliases
    Given the same instance is registered under two aliases
    When the system is started
    Then startup succeeds and the original serializer can be looked up by identifier

  @SCN-SER-003 @EARS-SER-002 @status:reverse-draft
  Scenario: Obtain the extension while it is being created
    Given a serializer factory is running
    When the factory looks up the system's SerializationExtension twice
    Then the same failure is returned both times and startup fails

  @SCN-SER-004 @EARS-SER-003 @status:reverse-draft
  Scenario: Configure an unregistered factory name
    Given the configured factory name is not in the typed configuration
    When the system is started
    Then a failure indicating the factory name is returned

  @SCN-SER-005 @EARS-SER-004 @status:reverse-draft
  Scenario: Look up a serializer from a type binding
    Given configuration binds one type and program code binds another type to the same serializer
    When the serializer is requested for each type
    Then lookups by type and by identifier return the same serializer

  @SCN-SER-006 @EARS-SER-005 @status:reverse-draft
  Scenario: Round-trip a byte array
    Given the default configuration is used
    When the byte array is round-tripped through both a byte sequence and a ByteBuffer
    Then the same byte sequence is obtained and the buffer position advances by the number of bytes read

  @SCN-SER-007 @EARS-SER-006 @status:reverse-draft
  Scenario: No matching binding exists
    Given an actor value and a type without a binding
    When an attempt is made to serialize messages of those types
    Then NotSerializable is returned

  @SCN-SER-008 @EARS-SER-007 @status:reverse-draft
  Scenario: A factory panics
    Given a serializer factory is registered
    When the factory panics during creation
    Then the panic propagates to the caller and the system is not returned

  @SCN-SER-009 @EARS-SER-008 @status:reverse-draft
  Scenario: A direct type binding does not match the startup registry
    Given a type descriptor constructed from another registry is used as a direct binding
    When the system is started with a name absent from its registry or that name bound to a different type
    Then a failure indicating the type's name is returned

  @SCN-SER-010 @EARS-SER-009 @status:reverse-draft
  Scenario: Round-trip an absent value and a unit-type value
    Given a unit-type value is bound to a serializer with an identifier other than 0
    When a message with an absent value and a unit-type value are each round-tripped
    Then identifier 0 yields the absent value and the unit-type value is yielded with its bound identifier

  @SCN-SER-011 @EARS-SER-010 @status:reverse-draft
  Scenario: Look up primitive serializers with the default bindings
    Given the system is started with the default configuration or a test configuration that allows Java serialization
    When serializers are looked up by the type names in reference.conf
    Then serializers with identifiers 18, 19, 20, 21, and 35 bound to those names are returned

  @SCN-SER-012 @EARS-SER-011 @status:reverse-draft
  Scenario: Round-trip integers
    Given Long and Int boundary values and random values exist
    When they are round-tripped through a byte array and buffers in both byte orders
    Then the array is written little-endian, the buffers are written in their byte order, and the same values are returned

  @SCN-SER-013 @EARS-SER-012 @status:reverse-draft
  Scenario: Read an integer from a short byte array
    Given one byte array is shorter than the fixed length and another is longer than that length
    When they are read by the Long, Int, and Boolean serializers
    Then reading the short array fails and the serializers read only the leading bytes of the long array

  @SCN-SER-014 @EARS-SER-013 @status:reverse-draft
  Scenario: Read a flag byte that is neither 0 nor 1
    Given all possible 1-byte values
    When they are read from byte arrays and buffers by the Boolean serializer
    Then only 0 and 1 become values and the others produce a failure indicating the signed byte

  @SCN-SER-015 @EARS-SER-014 @status:reverse-draft
  Scenario: Round-trip booleans
    Given false and true exist
    When they are round-tripped through byte arrays and buffers
    Then each value is written as a 1-byte flag and read back unchanged

  @SCN-SER-016 @EARS-SER-015 @status:reverse-draft
  Scenario: Round-trip strings
    Given empty, ASCII, accented, and random strings exist
    When they are round-tripped through byte arrays and buffers
    Then they are written in UTF-8 and the same strings are returned

  @SCN-SER-017 @EARS-SER-016 @status:reverse-draft
  Scenario: Round-trip ByteString
    Given empty, single-fragment, two-fragment, concatenated, sliced, and large concatenated ByteStrings exist
    When they are round-tripped through byte arrays and buffers
    Then they are written as a contiguous byte sequence and equal ByteStrings are returned

  @SCN-SER-018 @EARS-SER-017 @status:reverse-draft
  Scenario: Write a ByteString to a small buffer
    Given a buffer whose remaining space is smaller than the ByteString exists
    When the ByteString is written to the buffer
    Then only the part that fits is written and BufferOverflow is returned

  @SCN-SER-019 @EARS-SER-018 @status:reverse-draft
  Scenario: Look up the java.lang.String serializer
    Given the system is started with a test configuration that allows Java serialization and warnings are counted
    When the java.lang.String serializer is looked up
    Then StringSerializer is returned and no Java serializer warning is emitted

  @SCN-SER-020 @EARS-SER-019 @status:reverse-draft
  Scenario: Pass a value of a different type
    Given a set of primitive serializers and a value of a type that none of them handles
    When the serializers attempt to write the value to byte arrays and buffers
    Then Long, Int, String, and ByteString return ClassCast, Boolean returns IllegalArgument, and the buffer position does not move

  @SCN-SER-021 @EARS-SER-020 @status:reverse-draft
  Scenario: Override identifiers through configuration
    Given identifiers are configured in serialization-identifiers for built-in serializers and for a name read by a factory
    When the system is started
    Then serializers are registered with the configured identifiers and startup stops if identifiers overlap

  @SCN-SER-022 @EARS-SER-021 @status:reverse-draft
  Scenario: Bind ByteString by its abstract class name
    Given a different serializer is bound to org.apache.pekko.util.ByteString
    When the ByteString serializer is looked up with and without a binding for the concrete representation
    Then the concrete binding is selected when present and the abstract-name binding when absent

  @SCN-SER-023 @EARS-SER-022 @status:reverse-draft
  Scenario: Read invalid UTF-8
    Given invalid UTF-8 inputs such as encoded surrogates and truncated sequences and the corresponding strings observed through the JVM's public API
    When the serializer reads the inputs from byte arrays and buffers
    Then each result matches the string returned by the JVM's public API

  @SCN-SER-024 @EARS-SER-023 @status:reverse-draft
  Scenario: Pass an absent value
    Given primitive serializers and an absent value exist
    When the serializers attempt to write the absent value to byte arrays and buffers
    Then Long and Int write 0, String and ByteString return NullPointer, and Boolean returns IllegalArgument

  @SCN-SER-025 @EARS-SER-024 @status:reverse-draft
  Scenario: Look up a type that several bindings cover
    Given the serializers of SerializeSpec are bound to its marker interfaces and classes
    When the serializer of a type below them is looked up
    Then the most specific binding is chosen, the Java serializer steps back, and two unrelated bindings give 1 warning

  @SCN-SER-026 @EARS-SER-025 @status:reverse-draft
  Scenario: Look up types that take the Java serializer
    Given java.math.BigDecimal and a type that needs no verification are subtypes of java.io.Serializable
    When their serializers are looked up with each verification setting
    Then each lookup that is not exempt is warned about once

  @SCN-SER-027 @EARS-SER-026 @status:reverse-draft
  Scenario: Serialize a Pekko message with a foreign serializer
    Given a serializer from outside org.apache.pekko is bound to a type of Pekko
    When a message of a subtype is serialized
    Then 1 warning names the serializer and the type

  @SCN-SER-028 @EARS-SER-027 @status:reverse-draft
  Scenario: Read and write with the disabled Java serializer
    Given a type is a subtype of java.io.Serializable and has no other binding
    When a message of the type is written and bytes with identifier 1 are read
    Then each attempt is warned about and returns JavaSerializationDisabled

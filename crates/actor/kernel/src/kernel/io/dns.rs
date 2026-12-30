// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Parsers for the DNS name server and resolver configuration, and for DNS
//! messages in their wire format, the cache of resolved names, and the resolver.

pub mod client;
mod dns_ext;
mod dns_extension_id;
pub mod dns_protocol;
pub mod dns_resource_records;
mod domain_name;
mod message;
mod message_flags;
mod question;
mod record_class;
mod record_class_code;
mod record_type;
mod record_type_code;
pub mod resolver;
mod resource_record;
pub mod settings;
mod simple_dns_cache;
mod wire_format_error;
mod wire_reader;

pub use dns_ext::DnsExt;
pub use dns_extension_id::DnsExtensionId;
pub use domain_name::DomainName;
pub use message::Message;
pub use message_flags::MessageFlags;
pub use question::Question;
pub use record_class::RecordClass;
pub use record_class_code::RecordClassCode;
pub use record_type::RecordType;
pub use record_type_code::RecordTypeCode;
pub use resource_record::ResourceRecord;
pub use simple_dns_cache::SimpleDnsCache;
pub use wire_format_error::WireFormatError;
pub use wire_reader::WireReader;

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

use std::cell::RefCell;
use std::io::Error;

use socket2::Domain;

use super::of_any_family;

/// Asks a host that answers IPv6 with `code`. Returns what the caller gets, and the families it asked for.
fn ask(code: Option<i32>) -> (Result<bool, Option<i32>>, Vec<Domain>) {
  let asked = RefCell::new(Vec::new());
  let opened = of_any_family(|domain| {
    asked.borrow_mut().push(domain);
    match code.filter(|_| domain == Domain::IPV6) {
      | Some(code) => Err(Error::from_raw_os_error(code)),
      | None => Ok(()),
    }
  });
  (opened.map(|((), is_ipv6)| is_ipv6).map_err(|error| error.raw_os_error()), asked.into_inner())
}

/// Only a host without IPv6 gives an IPv4 socket, and no socket is opened to find that out.
#[test]
fn takes_ipv4_only_where_the_host_has_no_ipv6() {
  assert_eq!(ask(None), (Ok(true), vec![Domain::IPV6]));
  assert_eq!(ask(Some(libc::EAFNOSUPPORT)), (Ok(false), vec![Domain::IPV6, Domain::IPV4]));
  assert_eq!(ask(Some(libc::EMFILE)), (Err(Some(libc::EMFILE)), vec![Domain::IPV6]), "no descriptor is left");
}

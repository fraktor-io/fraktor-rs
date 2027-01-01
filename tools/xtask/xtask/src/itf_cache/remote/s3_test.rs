// SPDX-License-Identifier: Apache-2.0
use super::{Bucket, Credentials};

fn bucket(endpoint: &str) -> Result<Bucket, String> {
  let credentials = Credentials { access_key_id: "id".to_owned(), secret_access_key: "secret".to_owned() };
  Bucket::new(endpoint, "bucket", "us-east-1", credentials)
}

#[test]
fn the_url_and_the_signed_host_share_one_spelling() {
  for (given, endpoint, host) in [
    ("http://MinIO.Example:9000", "http://minio.example:9000", "minio.example:9000"),
    ("https://S3.Example:443/", "https://s3.example:443", "s3.example"),
    ("http://s3.example:80", "http://s3.example:80", "s3.example"),
  ] {
    let bucket = bucket(given).expect("valid endpoint");
    assert_eq!((bucket.endpoint.as_str(), bucket.host.as_str()), (endpoint, host), "{given}");
  }
}

#[test]
fn an_endpoint_with_a_path_or_a_user_is_refused() {
  for endpoint in ["minio.example", "http://", "http://a/b", "http://user@a"] {
    assert!(bucket(endpoint).is_err(), "{endpoint}");
  }
}

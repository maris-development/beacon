//! A persistent storage secret reaches the store of a table after a restart.
//!
//! The table load builds the store of its location, so the secrets must load first.

use crate::common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use common::restartable_runtime;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// An empty S3 `ListObjectsV2` answer.
const EMPTY_LISTING: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
<Name>probe</Name><Prefix>obs/</Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys>\
<IsTruncated>false</IsTruncated></ListBucketResult>";

/// An HTTP listener on `127.0.0.1` that counts connections and answers each request with an
/// empty S3 listing.
async fn counting_listener() -> (u16, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = accepted.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buffer = [0u8; 4096];
                let _ = socket.read(&mut buffer).await;
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{EMPTY_LISTING}",
                    EMPTY_LISTING.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (port, accepted)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_store_gets_its_persistent_secret_after_a_restart() {
    let (port, accepted) = counting_listener().await;
    let rt = restartable_runtime("persistent-secret-restart", |builder| {
        builder.with_secrets_encryption([7u8; 32])
    })
    .await;

    rt.sql(&format!(
        "CREATE PERSISTENT SECRET probe (TYPE S3, SCOPE 's3://probe', ENDPOINT 'http://127.0.0.1:{port}', REGION 'us-east-1', ALLOW_HTTP 'true', SKIP_SIGNATURE 'true')"
    ))
    .await;
    rt.sql("CREATE EXTERNAL TABLE probe_obs STORED AS PARQUET LOCATION 's3://probe/obs/'")
        .await;
    assert!(
        accepted.load(Ordering::SeqCst) > 0,
        "the table did not reach the secret endpoint before the restart"
    );

    let rt = rt.restart().await;
    accepted.store(0, Ordering::SeqCst);
    rt.sql("SELECT * FROM probe_obs").await;
    assert!(
        accepted.load(Ordering::SeqCst) > 0,
        "the store built at table load did not get the persistent secret"
    );
}

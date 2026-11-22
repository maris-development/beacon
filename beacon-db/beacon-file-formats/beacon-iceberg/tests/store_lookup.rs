//! A registered Iceberg table reads through the store the registry gives now,
//! not the store it got at registration. After a secret change the registry
//! builds a new store, and the next query must use it.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use beacon_datafusion_ext::listing_factory::ListingFactory;
use beacon_datafusion_ext::table_ext::TableDefinition;
use beacon_iceberg::IcebergTableDefinition;
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};
use url::Url;

/// The committed fixture: metadata 00000 to 00002 have 3 columns, 00003 and 00004 add `qc_flag`.
fn fixture_metadata() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../test-datasets/iceberg-example/metadata")
}

/// A store with the fixture under `obs/metadata`, without the metadata files that `skip` matches.
async fn store_with(skip: impl Fn(&str) -> bool) -> Arc<dyn ObjectStore> {
    let store = InMemory::new();
    for entry in std::fs::read_dir(fixture_metadata()).expect("read the fixture") {
        let entry = entry.expect("read a fixture entry");
        let name = entry.file_name().to_string_lossy().to_string();
        if skip(&name) {
            continue;
        }
        let bytes = std::fs::read(entry.path()).expect("read a fixture file");
        store
            .put(
                &ObjectPath::from(format!("obs/metadata/{name}")),
                PutPayload::from(bytes),
            )
            .await
            .expect("upload a fixture file");
    }
    Arc::new(store)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registered_table_reads_the_store_the_registry_gives_now() {
    let url = Url::parse("mem://bucket").unwrap();
    let old = store_with(|name| name.starts_with("00003") || name.starts_with("00004")).await;
    let new = store_with(|_| false).await;

    let ctx = Arc::new(SessionContext::new_with_config(
        SessionConfig::new().with_extension(Arc::new(ListingFactory::dynamic())),
    ));
    ctx.runtime_env().register_object_store(&url, old);

    let definition = IcebergTableDefinition {
        name: "obs".to_string(),
        location: "mem://bucket/obs".to_string(),
        options: HashMap::new(),
        definition: None,
    };
    let table = definition
        .build_provider(ctx.clone())
        .await
        .expect("the table opens on the old store");
    assert_eq!(table.schema().fields().len(), 3);

    // A secret change makes the registry give a new store for the same URL.
    ctx.runtime_env().register_object_store(&url, new);

    assert_eq!(
        table.schema().fields().len(),
        4,
        "the next query reads the metadata in the new store"
    );
}

//! Table types: `exkv` keeps CSV files in a Beacon object store, `expanic` panics in `create`,
//! `exstore` reads text files from a Beacon object store, and `exnd` returns `beacon.nd` columns.

use std::sync::Arc;

use async_trait::async_trait;
use beacon_plugin_sdk::datafusion::arrow::datatypes::SchemaRef;
use beacon_plugin_sdk::datafusion::catalog::{Session, TableProvider, TableProviderFactory};
use beacon_plugin_sdk::datafusion::common::{Result, plan_err};
use beacon_plugin_sdk::datafusion::datasource::TableType as DfTableType;
use beacon_plugin_sdk::datafusion::datasource::file_format::csv::CsvFormat;
use beacon_plugin_sdk::datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig,
};
use beacon_plugin_sdk::datafusion::logical_expr::dml::InsertOp;
use beacon_plugin_sdk::datafusion::logical_expr::{
    CreateExternalTable, Expr, TableProviderFilterPushDown,
};
use beacon_plugin_sdk::datafusion::physical_plan::ExecutionPlan;
use beacon_plugin_sdk::datafusion::arrow::array::{
    Float64Array, Int64Array, RecordBatch, StringArray,
};
use beacon_plugin_sdk::nd::encoding::{encode_nd_array, encode_nd_record_batch, nd_encoded_field};
use beacon_plugin_sdk::nd::{Dimension, Dimensions, NdArrowArray, NdRecordBatch};
use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Schema};
use beacon_plugin_sdk::datafusion::datasource::MemTable;
use beacon_plugin_sdk::object_store::store::{ObjectMeta, ObjectStoreExt};
use beacon_plugin_sdk::host::Host;
use beacon_plugin_sdk::table_type::TableType;
use futures::TryStreamExt;

/// A CSV listing table that claims `Inexact` for every filter, so Beacon applies them again.
#[derive(Debug)]
struct KvTable(Arc<ListingTable>);

#[async_trait]
impl TableProvider for KvTable {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn table_type(&self) -> DfTableType {
        DfTableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.0.scan(state, projection, &[], limit).await
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.0.insert_into(state, input, insert_op).await
    }
}

#[derive(Debug)]
struct KvFactory;

#[async_trait]
impl TableProviderFactory for KvFactory {
    async fn create(
        &self,
        state: &dyn Session,
        cmd: &CreateExternalTable,
    ) -> Result<Arc<dyn TableProvider>> {
        if cmd.schema.fields().is_empty() {
            return plan_err!("exkv tables need a column list");
        }
        // `tokio::fs` proves that `create` runs inside the plugin runtime.
        tokio::fs::try_exists(std::env::temp_dir()).await?;
        let mut folder = location(cmd)?.to_string();
        if !folder.ends_with('/') && !folder.ends_with('\\') {
            folder.push('/');
        }
        // Beacon resolves the folder, so the table reads and writes in its store.
        let url = Host::of(state)?.listing_url(&folder)?;
        let format = CsvFormat::default().with_has_header(false);
        let options = ListingOptions::new(Arc::new(format)).with_file_extension(".csv");
        let config = ListingTableConfig::new(url)
            .with_listing_options(options)
            .with_schema(Arc::clone(cmd.schema.inner()));
        Ok(Arc::new(KvTable(Arc::new(ListingTable::try_new(config)?))))
    }
}

/// The one `LOCATION` of `cmd`. These table types read one folder or file.
fn location(cmd: &CreateExternalTable) -> Result<&str> {
    match cmd.locations.as_slice() {
        [location] => Ok(location),
        _ => plan_err!("{} needs one LOCATION", cmd.name),
    }
}

#[derive(Debug)]
struct PanicFactory;

#[async_trait]
impl TableProviderFactory for PanicFactory {
    async fn create(
        &self,
        _state: &dyn Session,
        _cmd: &CreateExternalTable,
    ) -> Result<Arc<dyn TableProvider>> {
        panic!("expanic create");
    }
}

pub fn tables() -> Vec<TableType> {
    vec![
        TableType::new("exkv", Arc::new(KvFactory)),
        TableType::new("expanic", Arc::new(PanicFactory)),
        TableType::new("exstore", Arc::new(StoreFactory)),
        TableType::new("exnd", Arc::new(NdFactory)),
    ]
}

/// One nd batch on the grid `lat=2` x `lon=3`, with a rank-0 `station`.
fn nd_grid() -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("lat", DataType::Float64, true),
        Field::new("lon", DataType::Float64, true),
        Field::new("temp", DataType::Int64, true),
        Field::new("station", DataType::Utf8, true),
    ]));
    let lat = Dimension::new("lat", 2);
    let lon = Dimension::new("lon", 3);
    let grid = Dimensions::try_new(vec![lat.clone(), lon.clone()])?;
    let columns = vec![
        NdArrowArray::try_new(
            Arc::new(Float64Array::from(vec![10.0, 20.0])),
            Dimensions::try_new(vec![lat])?,
        )?,
        NdArrowArray::try_new(
            Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
            Dimensions::try_new(vec![lon])?,
        )?,
        NdArrowArray::try_new(
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
            grid.clone(),
        )?,
        NdArrowArray::try_new(Arc::new(StringArray::from(vec!["S1"])), Dimensions::scalar())?,
    ];
    encode_nd_record_batch(&NdRecordBatch::try_new(schema, columns, grid)?)
}

/// One nd batch with `pres(prof=2, level=3)`, `param(prof=2, calib=2)` and a rank-0
/// `station`. `pres` and `param` have no common grid.
fn nd_profiles() -> Result<RecordBatch> {
    let dims = |spec: &[(&str, usize)]| {
        let dims = spec.iter().map(|(name, size)| Dimension::new(*name, *size));
        Dimensions::try_new(dims.collect())
    };
    let columns = [
        NdArrowArray::try_new(
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
            dims(&[("prof", 2), ("level", 3)])?,
        )?,
        NdArrowArray::try_new(
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            dims(&[("prof", 2), ("calib", 2)])?,
        )?,
        NdArrowArray::try_new(Arc::new(StringArray::from(vec!["S1"])), Dimensions::scalar())?,
    ];
    let schema = Schema::new(vec![
        nd_encoded_field("pres", &DataType::Int64),
        nd_encoded_field("param", &DataType::Int64),
        nd_encoded_field("station", &DataType::Utf8),
    ]);
    let arrays = columns.iter().map(encode_nd_array).collect();
    Ok(RecordBatch::try_new(Arc::new(schema), arrays)?)
}

/// Makes a table with `beacon.nd` columns. Beacon broadcasts them to rows.
///
/// `LOCATION 'profiles'` gives the batch of `nd_profiles`. Each other location gives
/// the batch of `nd_grid`.
#[derive(Debug)]
struct NdFactory;

#[async_trait]
impl TableProviderFactory for NdFactory {
    async fn create(
        &self,
        _state: &dyn Session,
        cmd: &CreateExternalTable,
    ) -> Result<Arc<dyn TableProvider>> {
        let batch = if location(cmd)?.ends_with("profiles") {
            nd_profiles()?
        } else {
            nd_grid()?
        };
        Ok(Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]])?))
    }
}

/// A table over text files in a Beacon object store: one integer for each line.
///
/// `create` and each `scan` read the file through the object stores of the session.
#[derive(Debug)]
struct StoreTable {
    location: String,
    schema: SchemaRef,
}

fn store_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("base", DataType::Utf8, false),
    ]))
}

/// Reads the rows of each file that `location` matches, through the stores of `state`.
async fn store_rows(state: &dyn Session, location: &str) -> Result<RecordBatch> {
    let host = Host::of(state)?;
    let url = host.listing_url(location)?;
    let store = state.runtime_env().object_store(url.object_store())?;
    let files: Vec<ObjectMeta> = url
        .list_all_files(state, store.as_ref(), "")
        .await?
        .try_collect()
        .await?;
    if files.is_empty() {
        return plan_err!("exstore: file not found: {location}");
    }
    let mut values: Vec<i64> = Vec::new();
    for file in files {
        let bytes = store.get(&file.location).await?.bytes().await?;
        let text = String::from_utf8_lossy(&bytes);
        values.extend(text.lines().filter_map(|line| line.trim().parse::<i64>().ok()));
    }
    let base = host
        .datasets_base_url()
        .map(|url| url.to_string())
        .unwrap_or_default();
    let bases = StringArray::from(vec![base; values.len()]);
    Ok(RecordBatch::try_new(
        store_schema(),
        vec![Arc::new(Int64Array::from(values)), Arc::new(bases)],
    )?)
}

#[async_trait]
impl TableProvider for StoreTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> DfTableType {
        DfTableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let batch = store_rows(state, &self.location).await?;
        let table = MemTable::try_new(Arc::clone(&self.schema), vec![vec![batch]])?;
        table.scan(state, projection, &[], limit).await
    }
}

#[derive(Debug)]
struct StoreFactory;

#[async_trait]
impl TableProviderFactory for StoreFactory {
    async fn create(
        &self,
        state: &dyn Session,
        cmd: &CreateExternalTable,
    ) -> Result<Arc<dyn TableProvider>> {
        // The read fails the statement when the file is not in the store.
        let location = location(cmd)?;
        store_rows(state, location).await?;
        Ok(Arc::new(StoreTable {
            location: location.to_string(),
            schema: store_schema(),
        }))
    }
}

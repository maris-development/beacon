use std::{collections::HashMap, io::Read, sync::Arc, task::Poll};

use arrow::{
    array::{RecordBatch, RecordBatchOptions, StringArray},
    datatypes::{DataType, Field, SchemaRef},
    error::ArrowError,
};
use bytes::{Buf, Bytes};
use csv::StringRecord;
use futures::{Stream, StreamExt, TryStreamExt};
use indexmap::IndexMap;
use object_store::ObjectStoreExt;
use regex::Regex;
use tokio::io::AsyncBufReadExt;

use crate::{error::OdvError, OdvResult};

pub struct OdvReaderOptions {
    pub io_read_size: usize,
}

impl Default for OdvReaderOptions {
    fn default() -> Self {
        Self {
            io_read_size: 8 * 1024 * 1024,
        }
    }
}

pub struct OdvObjectReader {
    store: Arc<dyn object_store::ObjectStore>,
    path: object_store::path::Path,
    schema_mapper: Arc<OdvSchemaMapper>,
}

impl OdvObjectReader {
    pub async fn try_new(
        store: Arc<dyn object_store::ObjectStore>,
        path: object_store::path::Path,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let byte_stream = store.get(&path).await?.into_stream().map_err(Into::into);
        let schema_mapper = AsyncOdvDecoder::decode_schema_mapper(byte_stream).await?;
        Ok(Self {
            store,
            path,
            schema_mapper: Arc::new(schema_mapper),
        })
    }

    pub fn schema(&self) -> SchemaRef {
        self.schema_mapper.output_schema.clone()
    }

    pub async fn read_async(
        &self,
        projection: Option<Vec<usize>>,
    ) -> impl Stream<Item = Result<RecordBatch, ArrowError>> {
        let object = self.store.get(&self.path).await.unwrap();
        let stream = object.into_stream().map_err(Into::into);

        AsyncOdvDecoder::decode(stream, projection, self.schema_mapper.clone()).await
    }
}

pub struct OdvSchemaMapper {
    input_schema: SchemaRef,
    output_schema: SchemaRef,
    metadata_fields: indexmap::IndexMap<String, String>,
}

impl OdvSchemaMapper {
    pub fn output_schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    pub fn new(input_schema: SchemaRef) -> Self {
        let mut fields = vec![];
        let mut metadata_fields = indexmap::IndexMap::new();
        for field in input_schema.fields() {
            fields.push(field.as_ref().clone());
        }

        for field in input_schema.fields() {
            for (k, v) in field.metadata() {
                fields.push(Field::new(
                    format!("{}.{}", field.name(), k),
                    DataType::Utf8,
                    true,
                ));

                metadata_fields.insert(format!("{}.{}", field.name(), k), v.clone());
            }
        }

        Self {
            output_schema: Arc::new(arrow::datatypes::Schema::new(fields)),
            metadata_fields,
            input_schema,
        }
    }

    pub fn map_batch(
        &self,
        batch: RecordBatch,
        projection: Option<Arc<[usize]>>,
    ) -> Result<RecordBatch, ArrowError> {
        let mut schema = self.output_schema.clone();
        let mut arrays = batch.columns().to_vec();
        for (_, value) in self.metadata_fields.iter() {
            let array = Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                value.clone(),
                batch.num_rows(),
            )));

            arrays.push(array);
        }

        //Apply the projection
        if let Some(projection) = projection {
            let projection = projection.as_ref();
            arrays = projection
                .iter()
                .map(|&idx| arrays[idx].clone())
                .collect::<Vec<_>>();
            schema = Arc::new(schema.project(projection)?);
        }

        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(schema, arrays, &options)
    }
}

/// The UTF-8 byte order mark.
const UTF8_BOM: &[u8] = b"\xEF\xBB\xBF";

fn header_read_error(error: std::io::Error) -> ArrowError {
    ArrowError::IoError(format!("Failed to read ODV header: {error}"), error)
}

fn odv_to_arrow_error(error: OdvError) -> ArrowError {
    ArrowError::ExternalError(Box::new(error))
}

fn missing_header_row_error() -> ArrowError {
    odv_to_arrow_error(OdvError::MissingHeaderRow)
}

pub struct AsyncOdvDecoder;

impl AsyncOdvDecoder {
    pub async fn decode_schema_mapper<S: Stream<Item = Result<Bytes, std::io::Error>> + Unpin>(
        input: S,
    ) -> Result<OdvSchemaMapper, ArrowError> {
        let mut header_lines = Vec::new();
        let mut header_row = None;

        let mut stream_reader = tokio_util::io::StreamReader::new(input);
        let mut raw_line = Vec::new();
        let mut first_line = true;

        loop {
            raw_line.clear();
            let read = stream_reader
                .read_until(b'\n', &mut raw_line)
                .await
                .map_err(header_read_error)?;
            if read == 0 {
                break;
            }
            let mut line = Self::header_line_text(&raw_line);
            if first_line {
                // A UTF-8 byte order mark hides the comment prefix of the first line.
                if let Some(stripped) = line.strip_prefix('\u{feff}') {
                    line = stripped.to_string();
                }
                first_line = false;
            }
            if !line.starts_with("//") {
                header_row = Some(line);
                break;
            }
            header_lines.push(line);
        }

        let mut fields = indexmap::IndexMap::new();

        // Insert default fields that should always be there
        fields.insert(
            "Cruise".to_string(),
            Field::new("Cruise", DataType::Utf8, true),
        );
        fields.insert(
            "Station".to_string(),
            Field::new("Station", DataType::Utf8, true),
        );
        fields.insert("Type".to_string(), Field::new("Type", DataType::Utf8, true));
        fields.insert(
            "yyyy-mm-ddThh:mm:ss.sss".to_string(),
            Field::new(
                "yyyy-mm-ddThh:mm:ss.sss",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                true,
            ),
        );

        // Parse each header line
        for line in header_lines {
            if let Some(field) =
                AsyncOdvDecoder::odv_field_from_header(&line).map_err(odv_to_arrow_error)?
            {
                fields.insert(field.name().to_string(), field);
            }
        }

        // Parse header row
        let header_row = header_row.ok_or_else(missing_header_row_error)?;
        let header_row =
            AsyncOdvDecoder::header_row(&mut std::io::Cursor::new(header_row.as_bytes()))
                .map_err(odv_to_arrow_error)?;
        let odv_schema =
            AsyncOdvDecoder::parse_header_row_with_metadata_to_schema(&header_row, fields)
                .map_err(odv_to_arrow_error)?;

        Ok(OdvSchemaMapper::new(odv_schema))
    }

    /// The text of one raw header line without its line end. Bytes that are
    /// not UTF-8 (for example an ISO-8859-1 export) become U+FFFD.
    fn header_line_text(raw_line: &[u8]) -> String {
        let text = String::from_utf8_lossy(raw_line);
        text.trim_end_matches(['\n', '\r']).to_string()
    }

    pub async fn decode<S: Stream<Item = Result<Bytes, std::io::Error>> + Unpin>(
        input: S,
        projection: Option<Vec<usize>>,
        schema_mapper: Arc<OdvSchemaMapper>,
    ) -> impl Stream<Item = Result<RecordBatch, ArrowError>> {
        Self::decode_odv_body(input, projection.map(Into::into), schema_mapper)
    }

    /// The field a `MetaVariable` or `DataVariable` header line declares, or
    /// `None` for any other comment line. The attributes can come in any order;
    /// only `label` and `value_type` are required.
    fn odv_field_from_header(line: &str) -> OdvResult<Option<Field>> {
        let element_re =
            Regex::new(r#"^//<(MetaVariable|DataVariable)>(.*?)</(?:MetaVariable|DataVariable)>"#)
                .expect("valid regex");
        let attribute_re = Regex::new(r#"([A-Za-z_]+)="([^"]*)""#).expect("valid regex");

        if let Some(element) = element_re.captures(line) {
            let mut attributes = HashMap::new();
            for attribute in attribute_re.captures_iter(&element[2]) {
                attributes.insert(attribute[1].to_string(), attribute[2].to_string());
            }
            let (Some(label), Some(value_type)) =
                (attributes.get("label"), attributes.get("value_type"))
            else {
                return Ok(None);
            };
            let label = label.as_str();
            let empty = String::new();
            let qf_schema = attributes.get("qf_schema").unwrap_or(&empty).as_str();
            let comment = attributes.get("comment").unwrap_or(&empty).as_str();

            let mut metadata = HashMap::new();

            let units_re = Regex::new(r"^(.*?)\s*\[(.*?)\]$").unwrap();

            let field_name = if let Some(caps) = units_re.captures(label) {
                let name = caps.get(1).map_or("", |m| m.as_str());
                let units = caps.get(2).map_or("", |m| m.as_str());

                if !units.is_empty() {
                    metadata.insert("units".to_string(), units.to_string());
                }

                name.to_string()
            } else {
                label.to_string()
            };

            let data_type = match Self::value_type_to_arrow_type(value_type) {
                Ok(data_type) => data_type,
                Err(inner) => {
                    return Err(OdvError::ArrowFieldError {
                        inner: Box::new(inner),
                        field: field_name,
                    })
                }
            };
            let field = Field::new(field_name, data_type, true);

            if !qf_schema.is_empty() {
                metadata.insert("qf_schema".to_string(), qf_schema.to_string());
            }

            if !comment.is_empty() {
                metadata.insert("comment".to_string(), comment.to_string());
            }

            return Ok(Some(field.with_metadata(metadata)));
        }

        Ok(None)
    }

    fn value_type_to_arrow_type(value_type: &str) -> OdvResult<DataType> {
        match value_type {
            "INDEXED_TEXT" => Ok(DataType::Utf8),
            "BYTE" => Ok(DataType::Int8),
            "SHORT" => Ok(DataType::Int16),
            "UNSIGNED_SHORT" => Ok(DataType::UInt16),
            "INTEGER" => Ok(DataType::Int64),
            "FLOAT" => Ok(DataType::Float32),
            "DOUBLE" => Ok(DataType::Float64),
            _ if value_type.starts_with("TEXT:") => Ok(DataType::Utf8),
            dtype => Err(OdvError::UnsupportedDataType(dtype.to_string())),
        }
    }

    fn parse_header_row_with_metadata_to_schema(
        header: &StringRecord,
        discovered_fields: IndexMap<String, Field>,
    ) -> OdvResult<SchemaRef> {
        let mut schema_fields = vec![];

        fn remove_units(s: &str) -> &str {
            if let Some(pos) = s.rfind(" [") {
                if s.ends_with(']') {
                    return &s[..pos];
                }
            }
            s
        }

        for (_, name) in header.iter().enumerate() {
            let name = remove_units(name);
            if let Some(field) = discovered_fields.get(name) {
                if name.to_lowercase() == "time_iso8601" {
                    schema_fields.push(field.clone().with_data_type(DataType::Timestamp(
                        arrow::datatypes::TimeUnit::Millisecond,
                        None,
                    )));
                } else {
                    schema_fields.push(field.clone());
                }
            } else {
                //Field is not in schema, this means it can be a QF field or an unknown field
                if name.starts_with("QV:") {
                    //Its a QF field
                    //It should be in the form of QV:QF_SCHEMA_NAME:FIELD_NAME where the FIELD_NAME might be optional
                    // The field name can itself hold a colon.
                    let parts: Vec<&str> = name.splitn(3, ':').collect();

                    //If it only contains 2 parts, then the QF field is relative to the previous field
                    if parts.len() == 2 {
                        //Get the previous field
                        let previous_field = schema_fields
                            .last()
                            .ok_or(OdvError::QualityControlFieldNotFound(name.to_string()))?;
                        let qf_field = Field::new(
                            format!("{}_qc", previous_field.name()),
                            DataType::Utf8,
                            true,
                        );
                        schema_fields.push(qf_field);
                    } else if parts.len() == 3 {
                        //If it contains 3 parts, then the QF field is relative to last part which is the field name
                        let qf_field = Field::new(format!("{}_qc", parts[2]), DataType::Utf8, true);
                        schema_fields.push(qf_field);
                    } else {
                        //Invalid QF field
                        return Err(OdvError::InvalidQualityControlField(name.to_string()));
                    }
                } else {
                    //Its an unknown field
                    schema_fields.push(Field::new(name, DataType::Utf8, true));
                }
            }
        }

        Ok(Arc::new(arrow::datatypes::Schema::new(schema_fields)))
    }

    fn header_row(reader: &mut dyn Read) -> OdvResult<StringRecord> {
        let mut csv_builder = csv::ReaderBuilder::new();
        csv_builder
            .has_headers(true)
            .delimiter(b'\t')
            .comment(Some(b'/'));
        let mut csv_reader = csv_builder.from_reader(reader);
        let header_row = csv_reader
            .headers()
            .map_err(OdvError::HeaderRowError)?
            .clone();
        Ok(header_row)
    }

    fn decode_odv_body<S: Stream<Item = Result<Bytes, std::io::Error>> + Unpin>(
        input: S,
        projection: Option<Arc<[usize]>>,
        schema_mapper: Arc<OdvSchemaMapper>,
    ) -> impl Stream<Item = Result<RecordBatch, ArrowError>> {
        let decoder = arrow::csv::reader::ReaderBuilder::new(schema_mapper.input_schema.clone())
            .with_batch_size(32 * 1024)
            .with_comment(b'/')
            .with_delimiter(b'\t')
            .with_header(true)
            .build_decoder();

        let metadata_fields = Arc::new(schema_mapper.metadata_fields.clone());
        let output_schema = schema_mapper.output_schema.clone();

        Self::decode_byte_stream(decoder, input).map(move |maybe_batch| {
            let output_schema = output_schema.clone();
            let added_fields = metadata_fields.clone();
            let projection = projection.clone();
            maybe_batch.and_then(move |batch| {
                Self::decode_batch(output_schema, &added_fields, projection, batch)
            })
        })
    }

    fn decode_batch<P: AsRef<[usize]>>(
        output_schema: SchemaRef,
        metadata_fields: &indexmap::IndexMap<String, String>,
        projection: Option<P>,
        batch: RecordBatch,
    ) -> Result<RecordBatch, ArrowError> {
        let mut schema = output_schema;
        let mut arrays = batch.columns().to_vec();
        for (_, value) in metadata_fields.iter() {
            let array = Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                value.clone(),
                batch.num_rows(),
            )));

            arrays.push(array);
        }

        //Apply the projection
        if let Some(projection) = projection {
            let projection = projection.as_ref();
            arrays = projection
                .iter()
                .map(|&idx| arrays[idx].clone())
                .collect::<Vec<_>>();
            schema = Arc::new(schema.project(projection)?);
        }

        // An empty projection (for example `count(*)`) still carries the row count.
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(schema, arrays, &options)
    }

    fn decode_byte_stream<S: Stream<Item = Result<Bytes, std::io::Error>> + Unpin>(
        mut decoder: arrow::csv::reader::Decoder,
        mut input: S,
    ) -> impl Stream<Item = Result<RecordBatch, ArrowError>> {
        use futures::StreamExt;
        let mut buffered = Bytes::new();
        let mut at_start = true;
        futures::stream::poll_fn(move |cx| {
            loop {
                if buffered.is_empty() {
                    if let Some(b) = futures::ready!(input.poll_next_unpin(cx)) {
                        buffered = b?;
                        if at_start && !buffered.is_empty() {
                            if buffered.starts_with(UTF8_BOM) {
                                buffered.advance(UTF8_BOM.len());
                            }
                            at_start = false;
                        }
                        if buffered.is_empty() {
                            continue;
                        }
                    }
                    // Note: don't break on `None` as the decoder needs
                    // to be called with an empty array to delimit the
                    // final record
                }
                let decoded = match decoder.decode(buffered.as_ref()) {
                    Ok(0) => break,
                    Ok(decoded) => decoded,
                    Err(e) => return Poll::Ready(Some(Err(e))),
                };
                buffered.advance(decoded);
            }

            Poll::Ready(decoder.flush().transpose())
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::StreamExt;

    use crate::reader::OdvObjectReader;

    #[tokio::test]
    #[ignore = "This needs to be fixed"]
    async fn test_full_file() {
        let object_store =
            object_store::local::LocalFileSystem::new_with_prefix("./test-data/").unwrap();
        let path = object_store::path::Path::from("test_file.txt");

        let reader = OdvObjectReader::try_new(Arc::new(object_store), path)
            .await
            .unwrap();
        let mut async_stream = reader.read_async(None).await;

        let output_file = std::fs::File::create("./test-data/test_output.csv").unwrap();
        let mut writer = arrow::csv::Writer::new(output_file);

        while let Some(batch) = async_stream.next().await {
            let batch = batch.unwrap();
            writer.write(&batch).unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "This needs to be fixed"]
    async fn test_full_file_compressed() {
        let object_store =
            object_store::local::LocalFileSystem::new_with_prefix("./test-data/").unwrap();
        let path = object_store::path::Path::from("large_test_odv.txt");

        let reader = OdvObjectReader::try_new(Arc::new(object_store), path)
            .await
            .unwrap();
        let mut async_stream = reader.read_async(None).await;

        let output_file = std::fs::File::create("./test-data/test_output_compressed.csv").unwrap();
        let mut writer = arrow::csv::Writer::new(output_file);

        let mut counter = 0;
        while let Some(batch) = async_stream.next().await {
            let batch = batch.unwrap();
            counter += batch.num_rows();
            println!("Writing batch: {}", batch.num_rows());
            writer.write(&batch).unwrap();
            println!("Total rows written so far: {}", counter);
        }
        println!("Total rows written: {}", counter);
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn value_type_to_arrow_type_mapping() {
        let f = AsyncOdvDecoder::value_type_to_arrow_type;
        assert_eq!(f("INDEXED_TEXT").unwrap(), DataType::Utf8);
        assert_eq!(f("INTEGER").unwrap(), DataType::Int64);
        assert_eq!(f("FLOAT").unwrap(), DataType::Float32);
        assert_eq!(f("DOUBLE").unwrap(), DataType::Float64);
        assert_eq!(f("TEXT:5").unwrap(), DataType::Utf8);
        assert!(f("NONSENSE").is_err());
    }

    #[test]
    fn odv_field_from_header_extracts_name_units_and_metadata() {
        let line = r#"//<MetaVariable> label="Longitude [degrees east]" value_type="FLOAT" qf_schema="SEADATANET" comment="pos"</MetaVariable>"#;
        let field = AsyncOdvDecoder::odv_field_from_header(line)
            .unwrap()
            .unwrap();

        // Units in brackets are stripped from the name and stored as metadata.
        assert_eq!(field.name(), "Longitude");
        assert_eq!(field.data_type(), &DataType::Float32);
        assert_eq!(
            field.metadata().get("units").map(|s| s.as_str()),
            Some("degrees east")
        );
        assert_eq!(
            field.metadata().get("qf_schema").map(|s| s.as_str()),
            Some("SEADATANET")
        );
        assert_eq!(
            field.metadata().get("comment").map(|s| s.as_str()),
            Some("pos")
        );
    }

    #[test]
    fn odv_field_from_header_handles_no_units_and_non_matching_lines() {
        let line = r#"//<MetaVariable> label="Cruise" value_type="INDEXED_TEXT" qf_schema="SEADATANET" comment=""</MetaVariable>"#;
        let field = AsyncOdvDecoder::odv_field_from_header(line)
            .unwrap()
            .unwrap();
        assert_eq!(field.name(), "Cruise");
        assert_eq!(field.data_type(), &DataType::Utf8);
        assert!(field.metadata().get("units").is_none());
        // An empty comment is not recorded as metadata.
        assert!(field.metadata().get("comment").is_none());

        // Non-variable comment lines yield no field.
        assert!(
            AsyncOdvDecoder::odv_field_from_header("//<Encoding>UTF-8</Encoding>")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn schema_mapper_appends_and_fills_metadata_columns() {
        let field = Field::new("Temp", DataType::Float32, true).with_metadata(
            std::collections::HashMap::from([("units".to_string(), "degC".to_string())]),
        );
        let input = Arc::new(arrow::datatypes::Schema::new(vec![field]));
        let mapper = OdvSchemaMapper::new(input.clone());

        // Output schema = original columns + one Utf8 column per metadata entry.
        let out_schema = mapper.output_schema();
        let names: Vec<&str> = out_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(names, vec!["Temp", "Temp.units"]);

        let batch = RecordBatch::try_new(
            input.clone(),
            vec![
                Arc::new(arrow::array::Float32Array::from(vec![1.0_f32, 2.0]))
                    as Arc<dyn arrow::array::Array>,
            ],
        )
        .unwrap();
        let mapped = mapper.map_batch(batch, None).unwrap();
        assert_eq!(mapped.num_columns(), 2);
        assert_eq!(mapped.num_rows(), 2);
        let units = mapped
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(units.value(0), "degC");
        assert_eq!(units.value(1), "degC");
    }

    fn odv_document() -> String {
        [
            "//<Encoding>UTF-8</Encoding>",
            "//<DataType>Profiles</DataType>",
            r#"//<MetaVariable> label="Cruise" value_type="INDEXED_TEXT" qf_schema="SEADATANET" comment=""</MetaVariable>"#,
            r#"//<MetaVariable> label="Station" value_type="INDEXED_TEXT" qf_schema="SEADATANET" comment=""</MetaVariable>"#,
            r#"//<MetaVariable> label="Type" value_type="TEXT:2" qf_schema="SEADATANET" comment=""</MetaVariable>"#,
            r#"//<DataVariable> label="Depth [m]" value_type="FLOAT" qf_schema="SEADATANET" comment=""</DataVariable>"#,
            "Cruise\tStation\tType\tDepth [m]",
            "c1\t1\tB\t10.5",
        ]
        .join("\n")
    }

    fn byte_stream(doc: String) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Unpin {
        Box::pin(futures::stream::once(async move {
            Ok::<_, std::io::Error>(Bytes::from(doc.into_bytes()))
        }))
    }

    #[tokio::test]
    async fn decode_schema_mapper_and_body_from_in_memory_document() {
        let mapper = AsyncOdvDecoder::decode_schema_mapper(byte_stream(odv_document()))
            .await
            .unwrap();

        let names: Vec<String> = mapper
            .output_schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert!(names.iter().any(|n| n == "Cruise"));
        assert!(names.iter().any(|n| n == "Depth"));

        let mapper = Arc::new(mapper);
        let mut stream = AsyncOdvDecoder::decode(byte_stream(odv_document()), None, mapper).await;
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
        }
        assert_eq!(rows, 1);
    }

    fn raw_byte_stream(doc: Vec<u8>) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Unpin {
        Box::pin(futures::stream::once(async move {
            Ok::<_, std::io::Error>(Bytes::from(doc))
        }))
    }

    async fn count_rows(doc: Vec<u8>, projection: Option<Vec<usize>>) -> usize {
        let mapper = AsyncOdvDecoder::decode_schema_mapper(raw_byte_stream(doc.clone()))
            .await
            .expect("schema");
        let mut stream =
            AsyncOdvDecoder::decode(raw_byte_stream(doc), projection, Arc::new(mapper)).await;
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.expect("batch").num_rows();
        }
        rows
    }

    #[tokio::test]
    async fn non_utf8_header_line_decodes_lossy() {
        let mut doc = b"//<Creator>caf\xE9</Creator>\n".to_vec();
        doc.extend_from_slice(odv_document().as_bytes());
        let mapper = AsyncOdvDecoder::decode_schema_mapper(raw_byte_stream(doc))
            .await
            .expect("an ISO-8859-1 header line must not fail the schema");
        assert!(mapper.output_schema().field_with_name("Depth").is_ok());
    }

    #[tokio::test]
    async fn file_without_header_row_is_an_error() {
        let comments_only = b"//<Encoding>UTF-8</Encoding>\n//\n".to_vec();
        assert!(
            AsyncOdvDecoder::decode_schema_mapper(raw_byte_stream(comments_only))
                .await
                .is_err()
        );
        assert!(
            AsyncOdvDecoder::decode_schema_mapper(raw_byte_stream(Vec::new()))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn unknown_value_type_is_an_error() {
        let doc = [
            r#"//<DataVariable> label="X" value_type="COMPLEX" qf_schema="SEADATANET" comment=""</DataVariable>"#,
            "X",
            "1",
        ]
        .join("\n");
        assert!(
            AsyncOdvDecoder::decode_schema_mapper(raw_byte_stream(doc.into_bytes()))
                .await
                .is_err()
        );
    }

    #[test]
    fn small_integer_value_types_map_to_arrow() {
        let f = AsyncOdvDecoder::value_type_to_arrow_type;
        assert_eq!(f("BYTE").unwrap(), DataType::Int8);
        assert_eq!(f("SHORT").unwrap(), DataType::Int16);
        assert_eq!(f("UNSIGNED_SHORT").unwrap(), DataType::UInt16);
    }

    #[tokio::test]
    async fn quality_field_name_can_hold_a_colon() {
        let doc = [
            r#"//<DataVariable> label="Depth [m]" value_type="FLOAT" qf_schema="SEADATANET" comment=""</DataVariable>"#,
            "Depth [m]\tQV:SEADATANET:A:B",
            "10.5\t1",
        ]
        .join("\n");
        let mapper = AsyncOdvDecoder::decode_schema_mapper(raw_byte_stream(doc.into_bytes()))
            .await
            .expect("schema");
        assert!(mapper.output_schema().field_with_name("A:B_qc").is_ok());
    }

    #[test]
    fn header_attributes_in_any_order_without_qf_schema() {
        let line = r#"//<DataVariable> value_type="SHORT" comment="c" label="Flag" significant_digits="0"</DataVariable>"#;
        let field = AsyncOdvDecoder::odv_field_from_header(line)
            .unwrap()
            .expect("a field");
        assert_eq!(field.name(), "Flag");
        assert_eq!(field.data_type(), &DataType::Int16);
        assert!(field.metadata().get("qf_schema").is_none());
    }

    #[tokio::test]
    async fn utf8_byte_order_mark_is_skipped() {
        let mut doc = UTF8_BOM.to_vec();
        doc.extend_from_slice(odv_document().as_bytes());
        assert_eq!(count_rows(doc, None).await, 1);
    }

    #[tokio::test]
    async fn empty_projection_keeps_the_row_count() {
        assert_eq!(
            count_rows(odv_document().into_bytes(), Some(vec![])).await,
            1
        );
    }
}

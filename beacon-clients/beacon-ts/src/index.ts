/** Public API for the Beacon TypeScript SDK. */

export { BeaconClient } from "./client.js";
export type { QueryResult, QueryOptions } from "./client.js";
export { AdminClient } from "./admin.js";
export type {
  UploadResult,
  UploadProgress,
  UploadOptions,
  PrivilegeTarget,
  AuthUser,
  AuthRule,
  AuthRole,
  DatasetStorage,
  StorageKind,
} from "./admin.js";
export { Http, basicAuthHeader, ADMIN_API_PREFIX } from "./http.js";
export type { ClientOptions, FetchLike } from "./http.js";
export { BeaconError, ApiError, ConnectionError, TimeoutError } from "./errors.js";
export { getArrowDecoder, rowsFromTable, rowsFromBatch } from "./arrow.js";
export type {
  ArrowDecoder,
  ArrowTable,
  ArrowRecordBatch,
  ArrowVector,
  ArrowField,
  ArrowSchema,
} from "./arrow.js";
export { responseByteStream } from "./stream.js";
export { parseCsv, parseCsvRows } from "./csv.js";
export {
  QueryBuilder,
  ColumnRef,
  FilterNode,
  col,
  and,
  or,
  column,
  func,
  literal,
} from "./query-builder.js";
export type {
  Predicate,
  Fields,
  ColumnName,
  FilterValueOf,
  QueryRunner,
} from "./query-builder.js";
export type {
  Literal,
  FilterValue,
  Select,
  Filter,
  ComparisonFilter,
  From,
  Sort,
  Distinct,
  OutputFormat,
  SimpleOutputFormat,
  GeoParquetOptions,
  CombineAttrs,
  NetcdfCompression,
  NetcdfOutputOptions,
  Output,
  QueryBody,
  SqlQuery,
  StructuredQuery,
  QueryInput,
  Row,
  QueryMetricsView,
  Catalog,
  CatalogSchema,
  CatalogTable,
  CatalogsView,
  LogLevel,
  LogLine,
  LogOptions,
  RunningQuery,
  RunningQueryState,
  Crawler,
  ExternalTableSpec,
  TableDefinition,
} from "./types.js";

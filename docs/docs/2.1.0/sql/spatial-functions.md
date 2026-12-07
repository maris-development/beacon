---
description: The 123 spatial functions of Beacon, with PostGIS names. Every function, its arguments, its return type, its limits and an example with its real result.
aside: false
pageClass: wide-reference
---

# Spatial Functions

Beacon holds 123 spatial functions with PostGIS names: 118 scalar functions, 3 aggregate functions
and 2 window functions. This page lists every one of them.

A name is case insensitive. `ST_Distance` and `st_distance` are the same function.

Select a function name to show an example query and its result. Select **Show all examples** to
open all rows of a table. BeaconDB 2.1.0-rc.4 gave each result, except the result of
`ST_Transform`. The aggregate and window examples run over the `ocean_profiles` table of the
[sample data](/docs/2.1.0/sql/sample-data).

## Types in the tables below

| Type | Meaning |
| ---- | ------- |
| `GEOMETRY` | A geometry value. A GeoParquet column holds one. `ST_Point` builds one. |
| `BOX` | A bounding box. It holds four `DOUBLE` values. `ST_Envelope` and `ST_Extent` return one. |
| `DOUBLE` | A 64 bit float. |
| `INTEGER` | A 32 bit integer. |
| `BOOLEAN` | True or false. |
| `VARCHAR` | Text. |
| `VARBINARY` | Bytes. |
| `LIST` | A list of `VARBINARY`. `ST_Dump` returns one. |

**constant** after an argument type means the argument must be a literal. A column in that position
gives an error at plan time. Such an argument drives a setup step per batch, so the function cannot
rebuild it per row.

## Build a geometry

A netCDF, Zarr, CSV or Parquet table holds coordinate columns, not geometry. `ST_Point` builds a
geometry from two columns:

```sql
SELECT ST_AsText(ST_Point(longitude, latitude)) AS point
FROM read_parquet(['obs/*.parquet'])
```

A column without geometry metadata also reads as a geometry. A `VARCHAR` column reads as WKT. A
`VARBINARY` column reads as WKB. So a raw CSV column needs no cast.

A [GeoParquet](/docs/2.1.0/formats/geoparquet) file holds a geometry column, and Beacon decodes
it to native GeoArrow on read. Every function here reads such a column directly:

```sql
SELECT ST_AsText(ST_Extent(geometry)) AS extent
FROM read_geoparquet(['spatial/stations/*.geoparquet'])
```

:::tip
A filter over a GeoParquet geometry column also skips row groups. See
[what the scan skips](/docs/2.1.0/formats/geoparquet).
:::

## Accessors

An accessor reads one property of a geometry.

<FnTable>

<FnRow name="ST_X(geom)" args="`geom` GEOMETRY" returns="`DOUBLE`" desc="X ordinate of a point. It copies no data on a point column with separate coordinates.">

```sql
SELECT ST_X(ST_Point(4.9, 52.37)) AS result
```

```text
+--------+
| result |
+--------+
| 4.9    |
+--------+
```

</FnRow>

<FnRow name="ST_Y(geom)" args="`geom` GEOMETRY" returns="`DOUBLE`" desc="Y ordinate of a point.">

```sql
SELECT ST_Y(ST_Point(4.9, 52.37)) AS result
```

```text
+--------+
| result |
+--------+
| 52.37  |
+--------+
```

</FnRow>

<FnRow name="ST_Z(geom)" args="`geom` GEOMETRY" returns="`DOUBLE`" desc="Z ordinate. A 2D geometry returns `NULL`.">

```sql
SELECT ST_Z(ST_Point(4.9, 52.37, -10.0)) AS result
```

```text
+--------+
| result |
+--------+
| -10.0  |
+--------+
```

</FnRow>

<FnRow name="ST_M(geom)" args="`geom` GEOMETRY" returns="`DOUBLE`" desc="Measure value. A geometry without a measure returns `NULL`.">

```sql
SELECT ST_M(ST_Point(4.9, 52.37)) AS result
```

```text
+--------+
| result |
+--------+
| NULL   |
+--------+
```

</FnRow>

<FnRow name="ST_SRID(geom)" args="`geom` GEOMETRY" returns="`INTEGER`" desc="Coordinate reference system of the column. Every row returns the same value.">

```sql
SELECT ST_SRID(ST_SetSRID(ST_Point(4.9, 52.37), 4326)) AS result
```

```text
+--------+
| result |
+--------+
| 4326   |
+--------+
```

</FnRow>

<FnRow name="ST_GeometryType(geom)" args="`geom` GEOMETRY" returns="`VARCHAR`" desc="Type name, such as `ST_Point`.">

```sql
SELECT ST_GeometryType(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)')) AS result
```

```text
+---------------+
| result        |
+---------------+
| ST_LineString |
+---------------+
```

</FnRow>

<FnRow name="ST_Dimension(geom)" args="`geom` GEOMETRY" returns="`INTEGER`" desc="Topological dimension: 0, 1 or 2.">

```sql
SELECT ST_Dimension(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))')) AS result
```

```text
+--------+
| result |
+--------+
| 2      |
+--------+
```

</FnRow>

<FnRow name="ST_CoordDim(geom)" args="`geom` GEOMETRY" returns="`INTEGER`" desc="Number of ordinates per coordinate: 2, 3 or 4.">

```sql
SELECT ST_CoordDim(ST_Point(4.9, 52.37, -10.0)) AS result
```

```text
+--------+
| result |
+--------+
| 3      |
+--------+
```

</FnRow>

<FnRow name="ST_NPoints(geom)" args="`geom` GEOMETRY" returns="`INTEGER`" desc="Number of coordinates, at any depth.">

```sql
SELECT ST_NPoints(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))')) AS result
```

```text
+--------+
| result |
+--------+
| 5      |
+--------+
```

</FnRow>

<FnRow name="ST_NumPoints(geom)" args="`geom` GEOMETRY" returns="`INTEGER`" desc="Number of points of a line string. Another type returns `NULL`.">

```sql
SELECT ST_NumPoints(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)')) AS result
```

```text
+--------+
| result |
+--------+
| 3      |
+--------+
```

</FnRow>

<FnRow name="ST_NumGeometries(geom)" args="`geom` GEOMETRY" returns="`INTEGER`" desc="Number of parts of a collection.">

```sql
SELECT ST_NumGeometries(ST_GeomFromText('MULTIPOINT((0 0), (1 1), (2 2))')) AS result
```

```text
+--------+
| result |
+--------+
| 3      |
+--------+
```

</FnRow>

<FnRow name="ST_NumInteriorRings(geom)" args="`geom` GEOMETRY" returns="`INTEGER`" desc="Number of holes of a polygon.">

```sql
SELECT ST_NumInteriorRings(ST_GeomFromText('POLYGON((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 4 2, 4 4, 2 4, 2 2))')) AS result
```

```text
+--------+
| result |
+--------+
| 1      |
+--------+
```

</FnRow>

<FnRow name="ST_IsEmpty(geom)" args="`geom` GEOMETRY" returns="`BOOLEAN`" desc="True for an empty geometry.">

```sql
SELECT ST_IsEmpty(ST_GeomFromText('GEOMETRYCOLLECTION EMPTY')) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_IsClosed(geom)" args="`geom` GEOMETRY" returns="`BOOLEAN`" desc="True when the start point equals the end point.">

```sql
SELECT ST_IsClosed(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3, 0 0)')) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_IsRing(geom)" args="`geom` GEOMETRY" returns="`BOOLEAN`" desc="True for a line string that is closed and simple.">

```sql
SELECT ST_IsRing(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3, 0 0)')) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_IsSimple(geom)" args="`geom` GEOMETRY" returns="`BOOLEAN`" desc="True when a geometry crosses itself nowhere. An areal geometry is always simple.">

```sql
SELECT ST_IsSimple(ST_GeomFromText('LINESTRING(0 0, 4 4, 4 0, 0 4)')) AS result
```

```text
+--------+
| result |
+--------+
| false  |
+--------+
```

</FnRow>

</FnTable>

## Components

A component function returns one part of a geometry.

<FnTable>

<FnRow name="ST_StartPoint(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="First point of a line string.">

```sql
SELECT ST_AsText(ST_StartPoint(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)'))) AS result
```

```text
+------------+
| result     |
+------------+
| POINT(0 0) |
+------------+
```

</FnRow>

<FnRow name="ST_EndPoint(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Last point of a line string.">

```sql
SELECT ST_AsText(ST_EndPoint(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)'))) AS result
```

```text
+------------+
| result     |
+------------+
| POINT(4 3) |
+------------+
```

</FnRow>

<FnRow name="ST_PointN(geom, n)" args="`geom` GEOMETRY, `n` INTEGER" returns="`GEOMETRY`" desc="Point `n` of a line string. The index starts at 1. An index outside the line returns `NULL`.">

```sql
SELECT ST_AsText(ST_PointN(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)'), 2)) AS result
```

```text
+------------+
| result     |
+------------+
| POINT(4 0) |
+------------+
```

</FnRow>

<FnRow name="ST_ExteriorRing(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Shell of a polygon, as a line string.">

```sql
SELECT ST_AsText(ST_ExteriorRing(ST_GeomFromText('POLYGON((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 4 2, 4 4, 2 4, 2 2))'))) AS result
```

```text
+-------------------------------------+
| result                              |
+-------------------------------------+
| LINESTRING(0 0,10 0,10 10,0 10,0 0) |
+-------------------------------------+
```

</FnRow>

<FnRow name="ST_InteriorRingN(geom, n)" args="`geom` GEOMETRY, `n` INTEGER" returns="`GEOMETRY`" desc="Hole `n` of a polygon. The index starts at 1.">

```sql
SELECT ST_AsText(ST_InteriorRingN(ST_GeomFromText('POLYGON((0 0, 10 0, 10 10, 0 10, 0 0), (2 2, 4 2, 4 4, 2 4, 2 2))'), 1)) AS result
```

```text
+---------------------------------+
| result                          |
+---------------------------------+
| LINESTRING(2 2,4 2,4 4,2 4,2 2) |
+---------------------------------+
```

</FnRow>

<FnRow name="ST_GeometryN(geom, n)" args="`geom` GEOMETRY, `n` INTEGER" returns="`GEOMETRY`" desc="Part `n` of a collection. Index 1 returns the input when the input is no collection.">

```sql
SELECT ST_AsText(ST_GeometryN(ST_GeomFromText('MULTIPOINT((0 0), (1 1), (2 2))'), 2)) AS result
```

```text
+------------+
| result     |
+------------+
| POINT(1 1) |
+------------+
```

</FnRow>

</FnTable>

## Constructors

A constructor builds a geometry from plain columns.

<FnTable>

<FnRow name="ST_Point(x, y[, z])" args="`x` DOUBLE, `y` DOUBLE, `z` DOUBLE" returns="`GEOMETRY`" desc="Point from two or three ordinate columns. It adopts the input buffers and copies nothing. A third argument sets z, not the SRID.">

```sql
SELECT ST_AsText(ST_Point(4.9, 52.37)) AS result
```

```text
+------------------+
| result           |
+------------------+
| POINT(4.9 52.37) |
+------------------+
```

</FnRow>

<FnRow name="ST_MakePoint(x, y[, z])" args="`x` DOUBLE, `y` DOUBLE, `z` DOUBLE" returns="`GEOMETRY`" desc="The same function, under the PostGIS alias.">

```sql
SELECT ST_AsText(ST_MakePoint(4.9, 52.37, -10.0)) AS result
```

```text
+------------------------+
| result                 |
+------------------------+
| POINT Z(4.9 52.37 -10) |
+------------------------+
```

</FnRow>

<FnRow name="ST_PointZ(x, y[, z])" args="`x` DOUBLE, `y` DOUBLE, `z` DOUBLE" returns="`GEOMETRY`" desc="The same function. Two arguments return a 2D point. PostGIS needs three.">

```sql
SELECT ST_AsText(ST_PointZ(4.9, 52.37, -10.0)) AS result
```

```text
+------------------------+
| result                 |
+------------------------+
| POINT Z(4.9 52.37 -10) |
+------------------------+
```

</FnRow>

<FnRow name="ST_MakeLine(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`GEOMETRY`" desc="Two-point line from two point columns. There is no aggregate form.">

```sql
SELECT ST_AsText(ST_MakeLine(ST_Point(0.0, 0.0), ST_Point(4.0, 3.0))) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| LINESTRING(0 0,4 3) |
+---------------------+
```

</FnRow>

<FnRow name="ST_MakePolygon(ring)" args="`ring` GEOMETRY" returns="`GEOMETRY`" desc="Polygon from a closed line string. It builds the shell only, with no holes.">

```sql
SELECT ST_AsText(ST_MakePolygon(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3, 0 0)'))) AS result
```

```text
+----------------------------+
| result                     |
+----------------------------+
| POLYGON((0 0,4 0,4 3,0 0)) |
+----------------------------+
```

</FnRow>

<FnRow name="ST_MakeEnvelope(x1, y1, x2, y2)" args="four DOUBLE" returns="`GEOMETRY`" desc="Rectangle from four ordinates. It adopts all four input buffers. There is no fifth `srid` argument.">

```sql
SELECT ST_AsText(ST_MakeEnvelope(0.0, 0.0, 4.0, 3.0)) AS result
```

```text
+--------------------------------+
| result                         |
+--------------------------------+
| POLYGON((0 0,0 3,4 3,4 0,0 0)) |
+--------------------------------+
```

</FnRow>

<FnRow name="ST_MakeBox2D(x1, y1, x2, y2)" args="four DOUBLE" returns="`BOX`" desc="Box from four ordinates. **PostGIS takes two points here.**">

```sql
SELECT ST_AsText(ST_MakeBox2D(0.0, 0.0, 4.0, 3.0)) AS result
```

```text
+--------------------------------+
| result                         |
+--------------------------------+
| POLYGON((0 0,0 3,4 3,4 0,0 0)) |
+--------------------------------+
```

</FnRow>

</FnTable>

## Input and output

<FnTable>

<FnRow name="ST_AsText(geom)" args="`geom` GEOMETRY" returns="`VARCHAR`" desc="WKT text. There is no `maxdecimaldigits` argument.">

```sql
SELECT ST_AsText(ST_Point(4.9, 52.37)) AS result
```

```text
+------------------+
| result           |
+------------------+
| POINT(4.9 52.37) |
+------------------+
```

</FnRow>

<FnRow name="ST_AsBinary(geom)" args="`geom` GEOMETRY" returns="`VARBINARY`" desc="WKB bytes.">

```sql
SELECT encode(ST_AsBinary(ST_Point(1.0, 2.0)), 'hex') AS result
```

```text
+--------------------------------------------+
| result                                     |
+--------------------------------------------+
| 0101000000000000000000f03f0000000000000040 |
+--------------------------------------------+
```

</FnRow>

<FnRow name="ST_AsEWKB(geom)" args="`geom` GEOMETRY" returns="`VARBINARY`" desc="Extended WKB bytes. The SRID comes from the column metadata.">

```sql
SELECT encode(ST_AsEWKB(ST_SetSRID(ST_Point(1.0, 2.0), 4326)), 'hex') AS result
```

```text
+----------------------------------------------------+
| result                                             |
+----------------------------------------------------+
| 0101000020e6100000000000000000f03f0000000000000040 |
+----------------------------------------------------+
```

</FnRow>

<FnRow name="ST_AsGeoJSON(geom)" args="`geom` GEOMETRY" returns="`VARCHAR`" desc="GeoJSON text. It accepts a geometry only, not a row.">

```sql
SELECT ST_AsGeoJSON(ST_Point(4.9, 52.37)) AS result
```

```text
+--------------------------------------------+
| result                                     |
+--------------------------------------------+
| {"type":"Point","coordinates":[4.9,52.37]} |
+--------------------------------------------+
```

</FnRow>

<FnRow name="ST_GeomFromText(wkt)" args="`wkt` VARCHAR" returns="`GEOMETRY`" desc="Geometry from WKT. There is no `srid` argument. Call `ST_SetSRID` after it.">

```sql
SELECT ST_Length(ST_GeomFromText('LINESTRING(0 0, 4 3)')) AS result
```

```text
+--------+
| result |
+--------+
| 5.0    |
+--------+
```

</FnRow>

<FnRow name="ST_GeomFromWKB(bytes)" args="`bytes` VARBINARY" returns="`GEOMETRY`" desc="Geometry from WKB.">

```sql
SELECT ST_AsText(ST_GeomFromWKB(decode('0101000000000000000000f03f0000000000000040', 'hex'))) AS result
```

```text
+------------+
| result     |
+------------+
| POINT(1 2) |
+------------+
```

</FnRow>

<FnRow name="ST_GeomFromEWKB(bytes)" args="`bytes` VARBINARY" returns="`GEOMETRY`" desc="Geometry from extended WKB. **The SRID inside the value is lost.** Call `ST_SetSRID` after it.">

```sql
SELECT ST_AsText(ST_GeomFromEWKB(ST_AsEWKB(ST_SetSRID(ST_Point(1.0, 2.0), 4326)))) AS result
```

```text
+------------+
| result     |
+------------+
| POINT(1 2) |
+------------+
```

</FnRow>

<FnRow name="ST_GeomFromGeoJSON(json)" args="`json` VARCHAR" returns="`GEOMETRY`" desc="Geometry from GeoJSON.">

```sql
SELECT ST_AsText(ST_GeomFromGeoJSON('{"type": "Point", "coordinates": [4.9, 52.37]}')) AS result
```

```text
+------------------+
| result           |
+------------------+
| POINT(4.9 52.37) |
+------------------+
```

</FnRow>

<FnRow name="ST_GeoHash(geom[, prec])" args="`geom` GEOMETRY, `prec` INTEGER" returns="`VARCHAR`" desc="Geohash of a point. Another type returns `NULL`. The default precision is 20.">

```sql
SELECT ST_GeoHash(ST_Point(4.9, 52.37), 6) AS result
```

```text
+--------+
| result |
+--------+
| u173zt |
+--------+
```

</FnRow>

<FnRow name="ST_PointFromGeoHash(hash)" args="`hash` VARCHAR" returns="`GEOMETRY`" desc="Centre point of a geohash cell. There is no precision argument.">

```sql
SELECT ST_AsText(ST_PointFromGeoHash('u173zt')) AS result
```

```text
+------------------------------------------+
| result                                   |
+------------------------------------------+
| POINT(4.9053955078125 52.36907958984375) |
+------------------------------------------+
```

</FnRow>

</FnTable>

## Predicates

A predicate compares two geometries and returns true or false. Each one runs a bounding box test
first. The exact test then runs on the rows that pass.

<FnTable>

<FnRow name="ST_Intersects(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="True when the two share a point.">

```sql
SELECT ST_Intersects(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_Point(2.0, 2.0)) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_Disjoint(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="True when the two share no point.">

```sql
SELECT ST_Disjoint(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_Point(5.0, 5.0)) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_Contains(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="True when `a` holds `b`.">

```sql
SELECT ST_Contains(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_Point(2.0, 2.0)) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_ContainsProperly(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="True when `a` holds `b` and the boundaries meet nowhere.">

```sql
SELECT ST_ContainsProperly(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_Point(4.0, 2.0)) AS result
```

```text
+--------+
| result |
+--------+
| false  |
+--------+
```

</FnRow>

<FnRow name="ST_Within(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="True when `b` holds `a`.">

```sql
SELECT ST_Within(ST_Point(2.0, 2.0), ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))')) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_Covers(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="True when every point of `b` lies in `a`.">

```sql
SELECT ST_Covers(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_Point(4.0, 2.0)) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_CoveredBy(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="The reverse of `ST_Covers`.">

```sql
SELECT ST_CoveredBy(ST_Point(4.0, 2.0), ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))')) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_Touches(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="True when only the boundaries meet.">

```sql
SELECT ST_Touches(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_GeomFromText('POLYGON((4 0, 8 0, 8 4, 4 4, 4 0))')) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_Crosses(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="True when the interiors cross.">

```sql
SELECT ST_Crosses(ST_GeomFromText('LINESTRING(-1 2, 5 2)'), ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))')) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_Overlaps(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="True when the two overlap in part.">

```sql
SELECT ST_Overlaps(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_GeomFromText('POLYGON((2 2, 6 2, 6 6, 2 6, 2 2))')) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_Equals(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="True when the two cover the same points.">

```sql
SELECT ST_Equals(ST_GeomFromText('LINESTRING(0 0, 4 4)'), ST_GeomFromText('LINESTRING(4 4, 0 0)')) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_Relate(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`VARCHAR`" desc="The nine character DE-9IM matrix.">

```sql
SELECT ST_Relate(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_Point(2.0, 2.0)) AS result
```

```text
+-----------+
| result    |
+-----------+
| 0F2FF1FF2 |
+-----------+
```

</FnRow>

<FnRow name="ST_Relate(a, b, pattern)" args="`a` GEOMETRY, `b` GEOMETRY, `pattern` VARCHAR constant" returns="`BOOLEAN`" desc="True when the matrix matches the pattern.">

```sql
SELECT ST_Relate(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_Point(2.0, 2.0), 'T*****FF*') AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_DWithin(a, b, d)" args="`a` GEOMETRY, `b` GEOMETRY, `d` DOUBLE constant" returns="`BOOLEAN`" desc="True when the distance is `d` or less.">

```sql
SELECT ST_DWithin(ST_Point(0.0, 0.0), ST_Point(3.0, 4.0), 5.0) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_DFullyWithin(a, b, d)" args="`a` GEOMETRY, `b` GEOMETRY, `d` DOUBLE constant" returns="`BOOLEAN`" desc="True when every point pair lies within `d`.">

```sql
SELECT ST_DFullyWithin(ST_GeomFromText('LINESTRING(0 0, 1 0)'), ST_Point(0.0, 0.0), 2.0) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ST_BBoxIntersects(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`BOOLEAN`" desc="True when the two bounding boxes overlap. **PostGIS writes this as the `&amp;&amp;` operator.**">

```sql
SELECT ST_BBoxIntersects(ST_GeomFromText('LINESTRING(0 0, 4 4)'), ST_GeomFromText('LINESTRING(0 4, 4 0)')) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

</FnTable>

## Measurement

Every measurement is planar. Longitude and latitude data therefore returns degrees, not metres.
`ST_DistanceSphere` and `ST_DistanceSpheroid` are the two exceptions. Both return metres.

<FnTable>

<FnRow name="ST_Area(geom)" args="`geom` GEOMETRY" returns="`DOUBLE`" desc="Area.">

```sql
SELECT ST_Area(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))')) AS result
```

```text
+--------+
| result |
+--------+
| 16.0   |
+--------+
```

</FnRow>

<FnRow name="ST_Length(geom)" args="`geom` GEOMETRY" returns="`DOUBLE`" desc="Length of the lineal parts. A polygon returns zero.">

```sql
SELECT ST_Length(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)')) AS result
```

```text
+--------+
| result |
+--------+
| 7.0    |
+--------+
```

</FnRow>

<FnRow name="ST_Perimeter(geom)" args="`geom` GEOMETRY" returns="`DOUBLE`" desc="Perimeter of the areal parts.">

```sql
SELECT ST_Perimeter(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))')) AS result
```

```text
+--------+
| result |
+--------+
| 16.0   |
+--------+
```

</FnRow>

<FnRow name="ST_Distance(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`DOUBLE`" desc="Shortest distance.">

```sql
SELECT ST_Distance(ST_Point(0.0, 0.0), ST_Point(3.0, 4.0)) AS result
```

```text
+--------+
| result |
+--------+
| 5.0    |
+--------+
```

</FnRow>

<FnRow name="ST_MaxDistance(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`DOUBLE`" desc="Largest distance between two vertices. The cost is the product of the two vertex counts.">

```sql
SELECT ST_MaxDistance(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_Point(0.0, 0.0)) AS result
```

```text
+----------+
| result   |
+----------+
| 5.656854 |
+----------+
```

</FnRow>

<FnRow name="ST_HausdorffDistance(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`DOUBLE`" desc="Hausdorff distance. There is no `densifyFrac` argument.">

```sql
SELECT ST_HausdorffDistance(ST_GeomFromText('LINESTRING(0 0, 4 0)'), ST_GeomFromText('LINESTRING(0 1, 4 1)')) AS result
```

```text
+--------+
| result |
+--------+
| 1.0    |
+--------+
```

</FnRow>

<FnRow name="ST_FrechetDistance(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`DOUBLE`" desc="Fréchet distance of two line strings. Another type returns `NULL`.">

```sql
SELECT ST_FrechetDistance(ST_GeomFromText('LINESTRING(0 0, 4 0)'), ST_GeomFromText('LINESTRING(0 1, 4 1)')) AS result
```

```text
+--------+
| result |
+--------+
| 1.0    |
+--------+
```

</FnRow>

<FnRow name="ST_DistanceSphere(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`DOUBLE`" desc="Distance of two points on a sphere, in metres. **It takes two points only.**">

```sql
SELECT ST_DistanceSphere(ST_Point(4.9, 52.37), ST_Point(-0.13, 51.51)) AS result
```

```text
+---------------+
| result        |
+---------------+
| 357738.109605 |
+---------------+
```

</FnRow>

<FnRow name="ST_DistanceSpheroid(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`DOUBLE`" desc="Distance of two points on WGS 84, in metres. There is no spheroid argument.">

```sql
SELECT ST_DistanceSpheroid(ST_Point(4.9, 52.37), ST_Point(-0.13, 51.51)) AS result
```

```text
+---------------+
| result        |
+---------------+
| 358818.377403 |
+---------------+
```

</FnRow>

</FnTable>

## Linear reference

<FnTable>

<FnRow name="ST_ClosestPoint(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`GEOMETRY`" desc="Point of `a` nearest to `b`.">

```sql
SELECT ST_AsText(ST_ClosestPoint(ST_GeomFromText('LINESTRING(0 0, 4 0)'), ST_Point(1.0, 3.0))) AS result
```

```text
+------------+
| result     |
+------------+
| POINT(1 0) |
+------------+
```

</FnRow>

<FnRow name="ST_ShortestLine(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`GEOMETRY`" desc="Line between the two nearest points.">

```sql
SELECT ST_AsText(ST_ShortestLine(ST_GeomFromText('LINESTRING(0 0, 4 0)'), ST_Point(1.0, 3.0))) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| LINESTRING(1 0,1 3) |
+---------------------+
```

</FnRow>

<FnRow name="ST_LineLocatePoint(line, pt)" args="`line` GEOMETRY, `pt` GEOMETRY" returns="`DOUBLE`" desc="Position of a point on a line, from 0 to 1.">

```sql
SELECT ST_LineLocatePoint(ST_GeomFromText('LINESTRING(0 0, 4 0)'), ST_Point(1.0, 3.0)) AS result
```

```text
+--------+
| result |
+--------+
| 0.25   |
+--------+
```

</FnRow>

<FnRow name="ST_LineInterpolatePoint(line, f)" args="`line` GEOMETRY, `f` DOUBLE" returns="`GEOMETRY`" desc="Point at fraction `f` of a line. A fraction outside 0 to 1 returns `NULL`.">

```sql
SELECT ST_AsText(ST_LineInterpolatePoint(ST_GeomFromText('LINESTRING(0 0, 4 0)'), 0.25)) AS result
```

```text
+------------+
| result     |
+------------+
| POINT(1 0) |
+------------+
```

</FnRow>

</FnTable>

## Overlay

Each overlay function takes areal arguments only. Another type returns `NULL`.

<FnTable>

<FnRow name="ST_Union(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`GEOMETRY`" desc="Union of two areal geometries.">

```sql
SELECT ST_AsText(ST_Union(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_GeomFromText('POLYGON((2 2, 6 2, 6 6, 2 6, 2 2))'))) AS result
```

```text
+-------------------------------------------------------+
| result                                                |
+-------------------------------------------------------+
| MULTIPOLYGON(((0 4,0 0,4 0,4 2,6 2,6 6,2 6,2 4,0 4))) |
+-------------------------------------------------------+
```

</FnRow>

<FnRow name="ST_Intersection(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`GEOMETRY`" desc="Common part of two areal geometries.">

```sql
SELECT ST_AsText(ST_Intersection(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_GeomFromText('POLYGON((2 2, 6 2, 6 6, 2 6, 2 2))'))) AS result
```

```text
+---------------------------------------+
| result                                |
+---------------------------------------+
| MULTIPOLYGON(((2 4,2 2,4 2,4 4,2 4))) |
+---------------------------------------+
```

</FnRow>

<FnRow name="ST_Difference(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`GEOMETRY`" desc="Part of `a` outside `b`.">

```sql
SELECT ST_AsText(ST_Difference(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_GeomFromText('POLYGON((2 2, 6 2, 6 6, 2 6, 2 2))'))) AS result
```

```text
+-----------------------------------------------+
| result                                        |
+-----------------------------------------------+
| MULTIPOLYGON(((0 4,0 0,4 0,4 2,2 2,2 4,0 4))) |
+-----------------------------------------------+
```

</FnRow>

<FnRow name="ST_SymDifference(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`GEOMETRY`" desc="Part of either one, but not of both.">

```sql
SELECT ST_AsText(ST_SymDifference(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'), ST_GeomFromText('POLYGON((2 2, 6 2, 6 6, 2 6, 2 2))'))) AS result
```

```text
+-------------------------------------------------------------------------------+
| result                                                                        |
+-------------------------------------------------------------------------------+
| MULTIPOLYGON(((0 4,0 0,4 0,4 2,2 2,2 4,0 4)),((2 6,2 4,4 4,4 2,6 2,6 6,2 6))) |
+-------------------------------------------------------------------------------+
```

</FnRow>

</FnTable>

`ST_Union` with one argument is an error. PostGIS gives that name to an aggregate, and one name
cannot serve both registries here. The aggregate is [`ST_MemUnion`](#aggregate-functions).

## Processing

<FnTable>

<FnRow name="ST_Buffer(geom, d)" args="`geom` GEOMETRY, `d` DOUBLE" returns="`GEOMETRY`" desc="Area within distance `d`. It uses round joins and round caps. There is no style argument.">

```sql
SELECT ST_Area(ST_Buffer(ST_Point(0.0, 0.0), 1.0)) AS result
```

```text
+----------+
| result   |
+----------+
| 3.121445 |
+----------+
```

</FnRow>

<FnRow name="ST_ConvexHull(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Smallest convex polygon around a geometry.">

```sql
SELECT ST_AsText(ST_ConvexHull(ST_GeomFromText('MULTIPOINT((0 0), (4 0), (2 1), (2 3))'))) AS result
```

```text
+----------------------------+
| result                     |
+----------------------------+
| POLYGON((4 0,2 3,0 0,4 0)) |
+----------------------------+
```

</FnRow>

<FnRow name="ST_ConcaveHull(geom, pct)" args="`geom` GEOMETRY, `pct` DOUBLE" returns="`GEOMETRY`" desc="Concave hull. It supports no holes.">

```sql
SELECT ST_AsText(ST_ConcaveHull(ST_GeomFromText('MULTIPOINT((0 0), (4 0), (2 1), (2 3))'), 0.5)) AS result
```

```text
+----------------------------+
| result                     |
+----------------------------+
| POLYGON((4 0,2 3,0 0,4 0)) |
+----------------------------+
```

</FnRow>

<FnRow name="ST_OrientedEnvelope(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Smallest rectangle of any angle.">

```sql
SELECT ST_AsText(ST_OrientedEnvelope(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 2)'))) AS result
```

```text
+--------------------------------+
| result                         |
+--------------------------------+
| POLYGON((0 0,0 2,4 2,4 0,0 0)) |
+--------------------------------+
```

</FnRow>

<FnRow name="ST_Boundary(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Boundary of a geometry. A collection returns an empty boundary.">

```sql
SELECT ST_AsText(ST_Boundary(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)'))) AS result
```

```text
+-------------------------+
| result                  |
+-------------------------+
| MULTIPOINT((0 0),(4 3)) |
+-------------------------+
```

</FnRow>

<FnRow name="ST_Centroid(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Centre of mass.">

```sql
SELECT ST_AsText(ST_Centroid(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'))) AS result
```

```text
+------------+
| result     |
+------------+
| POINT(2 2) |
+------------+
```

</FnRow>

<FnRow name="ST_PointOnSurface(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="A point that lies on the geometry.">

```sql
SELECT ST_AsText(ST_PointOnSurface(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'))) AS result
```

```text
+------------+
| result     |
+------------+
| POINT(2 2) |
+------------+
```

</FnRow>

<FnRow name="ST_Simplify(geom, tol)" args="`geom` GEOMETRY, `tol` DOUBLE" returns="`GEOMETRY`" desc="Ramer-Douglas-Peucker simplification. There is no `preserveCollapsed` flag.">

```sql
SELECT ST_AsText(ST_Simplify(ST_GeomFromText('LINESTRING(0 0, 1 0.1, 2 0, 3 0.1, 4 0)'), 0.5)) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| LINESTRING(0 0,4 0) |
+---------------------+
```

</FnRow>

<FnRow name="ST_SimplifyVW(geom, tol)" args="`geom` GEOMETRY, `tol` DOUBLE" returns="`GEOMETRY`" desc="Visvalingam-Whyatt simplification.">

```sql
SELECT ST_AsText(ST_SimplifyVW(ST_GeomFromText('LINESTRING(0 0, 1 0.1, 2 0, 3 0.1, 4 0)'), 0.5)) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| LINESTRING(0 0,4 0) |
+---------------------+
```

</FnRow>

<FnRow name="ST_Segmentize(geom, max)" args="`geom` GEOMETRY, `max` DOUBLE" returns="`GEOMETRY`" desc="Split every segment longer than `max`. A length of zero or less returns `NULL`.">

```sql
SELECT ST_AsText(ST_Segmentize(ST_GeomFromText('LINESTRING(0 0, 4 0)'), 1.0)) AS result
```

```text
+---------------------------------+
| result                          |
+---------------------------------+
| LINESTRING(0 0,1 0,2 0,3 0,4 0) |
+---------------------------------+
```

</FnRow>

<FnRow name="ST_RemoveRepeatedPoints(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Drop repeated coordinates. There is no tolerance argument.">

```sql
SELECT ST_AsText(ST_RemoveRepeatedPoints(ST_GeomFromText('LINESTRING(0 0, 0 0, 4 0, 4 0, 4 3)'))) AS result
```

```text
+-------------------------+
| result                  |
+-------------------------+
| LINESTRING(0 0,4 0,4 3) |
+-------------------------+
```

</FnRow>

<FnRow name="ST_Reverse(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Reverse the coordinate order.">

```sql
SELECT ST_AsText(ST_Reverse(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)'))) AS result
```

```text
+-------------------------+
| result                  |
+-------------------------+
| LINESTRING(4 3,4 0,0 0) |
+-------------------------+
```

</FnRow>

<FnRow name="ST_ForcePolygonCCW(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Counter-clockwise shell.">

```sql
SELECT ST_AsText(ST_ForcePolygonCCW(ST_GeomFromText('POLYGON((0 0, 0 4, 4 4, 4 0, 0 0))'))) AS result
```

```text
+--------------------------------+
| result                         |
+--------------------------------+
| POLYGON((0 0,4 0,4 4,0 4,0 0)) |
+--------------------------------+
```

</FnRow>

<FnRow name="ST_ForcePolygonCW(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Clockwise shell.">

```sql
SELECT ST_AsText(ST_ForcePolygonCW(ST_GeomFromText('POLYGON((0 0, 4 0, 4 4, 0 4, 0 0))'))) AS result
```

```text
+--------------------------------+
| result                         |
+--------------------------------+
| POLYGON((0 0,0 4,4 4,4 0,0 0)) |
+--------------------------------+
```

</FnRow>

<FnRow name="ST_Force2D(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Drop the Z ordinate. It drops one buffer handle and copies nothing.">

```sql
SELECT ST_AsText(ST_Force2D(ST_Point(4.9, 52.37, -10.0))) AS result
```

```text
+------------------+
| result           |
+------------------+
| POINT(4.9 52.37) |
+------------------+
```

</FnRow>

<FnRow name="ST_Force3D(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Add a Z ordinate of zero.">

```sql
SELECT ST_AsText(ST_Force3D(ST_Point(4.9, 52.37))) AS result
```

```text
+----------------------+
| result               |
+----------------------+
| POINT Z(4.9 52.37 0) |
+----------------------+
```

</FnRow>

<FnRow name="ST_FlipCoordinates(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Swap X and Y. It swaps two buffer handles and copies nothing.">

```sql
SELECT ST_AsText(ST_FlipCoordinates(ST_Point(4.9, 52.37))) AS result
```

```text
+------------------+
| result           |
+------------------+
| POINT(52.37 4.9) |
+------------------+
```

</FnRow>

<FnRow name="ST_SetSRID(geom, srid)" args="`geom` GEOMETRY, `srid` INTEGER constant" returns="`GEOMETRY`" desc="Set the coordinate reference system. It reads no row, because it changes the column type.">

```sql
SELECT ST_SRID(ST_SetSRID(ST_Point(4.9, 52.37), 4326)) AS result
```

```text
+--------+
| result |
+--------+
| 4326   |
+--------+
```

</FnRow>

</FnTable>

`ST_SimplifyPreserveTopology` is absent. The library behind these functions has no topology-safe
simplification. `ST_SimplifyVW` is close, but it gives no guarantee.

## Validity

<FnTable>

<FnRow name="ST_IsValid(geom)" args="`geom` GEOMETRY" returns="`BOOLEAN`" desc="True for a valid geometry.">

```sql
SELECT ST_IsValid(ST_GeomFromText('POLYGON((0 0, 4 4, 4 0, 0 4, 0 0))')) AS result
```

```text
+--------+
| result |
+--------+
| false  |
+--------+
```

</FnRow>

<FnRow name="ST_IsValidReason(geom)" args="`geom` GEOMETRY" returns="`VARCHAR`" desc="Text that names the fault. A valid geometry returns `Valid Geometry`.">

```sql
SELECT ST_IsValidReason(ST_GeomFromText('POLYGON((0 0, 4 4, 4 0, 0 4, 0 0))')) AS result
```

```text
+---------------------------------------+
| result                                |
+---------------------------------------+
| exterior ring has a self-intersection |
+---------------------------------------+
```

</FnRow>

<FnRow name="ST_MakeValid(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Repair an areal geometry. Another type passes through.">

```sql
SELECT ST_NumGeometries(ST_MakeValid(ST_GeomFromText('POLYGON((0 0, 4 4, 4 0, 0 4, 0 0))'))) AS parts,
       ST_Area(ST_MakeValid(ST_GeomFromText('POLYGON((0 0, 4 4, 4 0, 0 4, 0 0))'))) AS area,
       ST_IsValid(ST_MakeValid(ST_GeomFromText('POLYGON((0 0, 4 4, 4 0, 0 4, 0 0))'))) AS valid
```

```text
+-------+------+-------+
| parts | area | valid |
+-------+------+-------+
| 2     | 8.0  | true  |
+-------+------+-------+
```

The repair splits the crossed polygon into two triangles. The order of the two parts can change
from one run to the next.

</FnRow>

</FnTable>

## Affine

Every argument after the geometry must be a constant.

<FnTable>

<FnRow name="ST_Translate(geom, dx, dy)" args="`geom` GEOMETRY, `dx` DOUBLE constant, `dy` DOUBLE constant" returns="`GEOMETRY`" desc="Move a geometry. There is no 3D form.">

```sql
SELECT ST_AsText(ST_Translate(ST_Point(1.0, 2.0), 10.0, 20.0)) AS result
```

```text
+--------------+
| result       |
+--------------+
| POINT(11 22) |
+--------------+
```

</FnRow>

<FnRow name="ST_Scale(geom, xf, yf)" args="`geom` GEOMETRY, `xf` DOUBLE constant, `yf` DOUBLE constant" returns="`GEOMETRY`" desc="Scale about the origin.">

```sql
SELECT ST_AsText(ST_Scale(ST_GeomFromText('LINESTRING(1 1, 2 2)'), 2.0, 3.0)) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| LINESTRING(2 3,4 6) |
+---------------------+
```

</FnRow>

<FnRow name="ST_Rotate(geom, rad)" args="`geom` GEOMETRY, `rad` DOUBLE constant" returns="`GEOMETRY`" desc="Rotate about the origin. The angle is in radians.">

```sql
SELECT ST_AsText(ST_Rotate(ST_Point(2.0, 0.0), 3.141592653589793)) AS result
```

```text
+----------------------------------------------+
| result                                       |
+----------------------------------------------+
| POINT(-2 0.00000000000000024492935982947064) |
+----------------------------------------------+
```

</FnRow>

<FnRow name="ST_Affine(geom, a, b, d, e, xoff, yoff)" args="`geom` GEOMETRY, six DOUBLE constant" returns="`GEOMETRY`" desc="2D affine transform. There is no twelve argument 3D form.">

```sql
SELECT ST_AsText(ST_Affine(ST_Point(1.0, 1.0), 2.0, 0.0, 0.0, 2.0, 10.0, 20.0)) AS result
```

```text
+--------------+
| result       |
+--------------+
| POINT(12 22) |
+--------------+
```

</FnRow>

</FnTable>

## Bounding box

A box column holds four `DOUBLE` buffers. An ordinate accessor therefore hands back one buffer and
allocates nothing.

<FnTable>

<FnRow name="ST_Envelope(geom)" args="`geom` GEOMETRY" returns="`BOX`" desc="Bounding box of a geometry. It reads as `ST_Polygon`.">

```sql
SELECT ST_AsText(ST_Envelope(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)'))) AS result
```

```text
+--------------------------------+
| result                         |
+--------------------------------+
| POLYGON((0 0,0 3,4 3,4 0,0 0)) |
+--------------------------------+
```

</FnRow>

<FnRow name="ST_Expand(geom, d)" args="`geom` GEOMETRY, `d` DOUBLE" returns="`BOX`" desc="Bounding box grown by `d`. There is no per-axis form.">

```sql
SELECT ST_AsText(ST_Expand(ST_Point(2.0, 2.0), 1.0)) AS result
```

```text
+--------------------------------+
| result                         |
+--------------------------------+
| POLYGON((1 1,1 3,3 3,3 1,1 1)) |
+--------------------------------+
```

</FnRow>

<FnRow name="ST_XMin(geom)" args="`geom` GEOMETRY or BOX" returns="`DOUBLE`" desc="Smallest X.">

```sql
SELECT ST_XMin(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)')) AS result
```

```text
+--------+
| result |
+--------+
| 0.0    |
+--------+
```

</FnRow>

<FnRow name="ST_YMin(geom)" args="`geom` GEOMETRY or BOX" returns="`DOUBLE`" desc="Smallest Y.">

```sql
SELECT ST_YMin(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)')) AS result
```

```text
+--------+
| result |
+--------+
| 0.0    |
+--------+
```

</FnRow>

<FnRow name="ST_XMax(geom)" args="`geom` GEOMETRY or BOX" returns="`DOUBLE`" desc="Largest X.">

```sql
SELECT ST_XMax(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)')) AS result
```

```text
+--------+
| result |
+--------+
| 4.0    |
+--------+
```

</FnRow>

<FnRow name="ST_YMax(geom)" args="`geom` GEOMETRY or BOX" returns="`DOUBLE`" desc="Largest Y.">

```sql
SELECT ST_YMax(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)')) AS result
```

```text
+--------+
| result |
+--------+
| 3.0    |
+--------+
```

</FnRow>

<FnRow name="ST_ZMin(geom)" args="`geom` GEOMETRY or BOX" returns="`DOUBLE`" desc="Always `NULL`. The box pass is two-dimensional.">

```sql
SELECT ST_ZMin(ST_Point(4.9, 52.37, -10.0)) AS result
```

```text
+--------+
| result |
+--------+
| NULL   |
+--------+
```

</FnRow>

<FnRow name="ST_ZMax(geom)" args="`geom` GEOMETRY or BOX" returns="`DOUBLE`" desc="Always `NULL`.">

```sql
SELECT ST_ZMax(ST_Point(4.9, 52.37, -10.0)) AS result
```

```text
+--------+
| result |
+--------+
| NULL   |
+--------+
```

</FnRow>

</FnTable>

## Tessellation

<FnTable>

<FnRow name="ST_DelaunayTriangles(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Delaunay triangulation. It always returns a collection.">

```sql
SELECT ST_AsText(ST_DelaunayTriangles(ST_GeomFromText('MULTIPOINT((0 0), (4 0), (0 4))'))) AS result
```

```text
+----------------------------+
| result                     |
+----------------------------+
| POLYGON((0 4,0 0,4 0,0 4)) |
+----------------------------+
```

</FnRow>

<FnRow name="ST_VoronoiPolygons(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Voronoi cells as polygons. It clips each cell to the input extent plus 50 percent.">

```sql
SELECT ST_NumGeometries(ST_VoronoiPolygons(ST_GeomFromText('MULTIPOINT((0 0), (4 0), (2 4))'))) AS result
```

```text
+--------+
| result |
+--------+
| 3      |
+--------+
```

</FnRow>

<FnRow name="ST_VoronoiLines(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Voronoi cell edges as lines.">

```sql
SELECT ST_AsText(ST_VoronoiLines(ST_GeomFromText('MULTIPOINT((0 0), (4 0), (2 4))'))) AS result
```

```text
+------------------------------------------------------------+
| result                                                     |
+------------------------------------------------------------+
| MULTILINESTRING((2 1.5,2 -2),(2 1.5,6 3.5),(2 1.5,-2 3.5)) |
+------------------------------------------------------------+
```

</FnRow>

<FnRow name="ST_ChaikinSmoothing(geom, n)" args="`geom` GEOMETRY, `n` INTEGER" returns="`GEOMETRY`" desc="Chaikin smoothing. The limit is 8 rounds, because each round doubles the vertex count.">

```sql
SELECT ST_AsText(ST_ChaikinSmoothing(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 4)'), 1)) AS result
```

```text
+-------------------------------------+
| result                              |
+-------------------------------------+
| LINESTRING(0 0,1 0,3 0,4 1,4 3,4 4) |
+-------------------------------------+
```

</FnRow>

</FnTable>

## Bearings

<FnTable>

<FnRow name="ST_Azimuth(a, b)" args="`a` GEOMETRY, `b` GEOMETRY" returns="`DOUBLE`" desc="Bearing of two points, in radians clockwise from north, on WGS 84. Two equal points return `NULL`.">

```sql
SELECT degrees(ST_Azimuth(ST_Point(0.0, 0.0), ST_Point(1.0, 0.0))) AS result
```

```text
+--------+
| result |
+--------+
| 90.0   |
+--------+
```

</FnRow>

<FnRow name="ST_Project(pt, dist, azim)" args="`pt` GEOMETRY, `dist` DOUBLE, `azim` DOUBLE" returns="`GEOMETRY`" desc="Point at a distance in metres and a bearing in radians, on WGS 84.">

```sql
SELECT ST_AsText(ST_Project(ST_Point(0.0, 0.0), 111320.0, radians(90.0))) AS result
```

```text
+-----------------------------+
| result                      |
+-----------------------------+
| POINT(1.0000045742818513 0) |
+-----------------------------+
```

</FnRow>

</FnTable>

## Edits

<FnTable>

<FnRow name="ST_Multi(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Wrap a geometry in its multi form.">

```sql
SELECT ST_AsText(ST_Multi(ST_Point(4.9, 52.37))) AS result
```

```text
+-------------------------+
| result                  |
+-------------------------+
| MULTIPOINT((4.9 52.37)) |
+-------------------------+
```

</FnRow>

<FnRow name="ST_Points(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Every coordinate as one multi point.">

```sql
SELECT ST_AsText(ST_Points(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)'))) AS result
```

```text
+-------------------------------+
| result                        |
+-------------------------------+
| MULTIPOINT((0 0),(4 0),(4 3)) |
+-------------------------------+
```

</FnRow>

<FnRow name="ST_SnapToGrid(geom, size)" args="`geom` GEOMETRY, `size` DOUBLE" returns="`GEOMETRY`" desc="Round every coordinate onto a grid. One size serves both axes. A size of zero or less returns `NULL`.">

```sql
SELECT ST_AsText(ST_SnapToGrid(ST_Point(4.912, 52.378), 0.5)) AS result
```

```text
+---------------+
| result        |
+---------------+
| POINT(5 52.5) |
+---------------+
```

</FnRow>

<FnRow name="ST_AddPoint(line, pt[, pos])" args="`line` GEOMETRY, `pt` GEOMETRY, `pos` INTEGER" returns="`GEOMETRY`" desc="Add a point to a line string. The index starts at 0. It appends when you omit the position.">

```sql
SELECT ST_AsText(ST_AddPoint(ST_GeomFromText('LINESTRING(0 0, 4 0)'), ST_Point(4.0, 3.0))) AS result
```

```text
+-------------------------+
| result                  |
+-------------------------+
| LINESTRING(0 0,4 0,4 3) |
+-------------------------+
```

</FnRow>

<FnRow name="ST_RemovePoint(line, pos)" args="`line` GEOMETRY, `pos` INTEGER" returns="`GEOMETRY`" desc="Remove a point from a line string. It returns `NULL` when fewer than two vertices remain.">

```sql
SELECT ST_AsText(ST_RemovePoint(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)'), 1)) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| LINESTRING(0 0,4 3) |
+---------------------+
```

</FnRow>

<FnRow name="ST_SetPoint(line, pos, pt)" args="`line` GEOMETRY, `pos` INTEGER, `pt` GEOMETRY" returns="`GEOMETRY`" desc="Replace a point of a line string. Note the order: the position comes first.">

```sql
SELECT ST_AsText(ST_SetPoint(ST_GeomFromText('LINESTRING(0 0, 4 0, 4 3)'), 1, ST_Point(2.0, 0.0))) AS result
```

```text
+-------------------------+
| result                  |
+-------------------------+
| LINESTRING(0 0,2 0,4 3) |
+-------------------------+
```

</FnRow>

<FnRow name="ST_Dump(geom)" args="`geom` GEOMETRY" returns="`LIST`" desc="Parts of a collection, as a list of WKB.">

```sql
SELECT ST_AsText(unnest(ST_Dump(ST_GeomFromText('MULTIPOINT((0 0), (1 1), (2 2))')))) AS result
```

```text
+------------+
| result     |
+------------+
| POINT(0 0) |
| POINT(1 1) |
| POINT(2 2) |
+------------+
```

</FnRow>

</FnTable>

`ST_Dump` returns a list, because a scalar function returns one value per row. Expand it with
`unnest`:

```sql
SELECT ST_AsText(unnest(ST_Dump(geometry))) AS part
FROM read_geoparquet(['shapes/*.geoparquet'])
```

The parts are WKB, not geometry. `unnest` drops the metadata of the child field, so a list of
geometry arrives as a plain struct. A `VARBINARY` column always reads as WKB, so the parts stay
usable with no cast.

## Aggregate functions

An aggregate function reads every row of a group and returns one value.

<FnTable>

<FnRow name="ST_Extent(geom)" args="`geom` GEOMETRY" returns="`BOX`" desc="Bounding box of every row. The state is four `DOUBLE` values, so it builds no geometry.">

```sql
SELECT ST_AsText(ST_Extent(ST_Point(longitude, latitude))) AS result
FROM ocean_profiles
```

```text
+---------------------------------------------------------------+
| result                                                        |
+---------------------------------------------------------------+
| POLYGON((-20.4 45.2,-20.4 57.6,3.4 57.6,3.4 45.2,-20.4 45.2)) |
+---------------------------------------------------------------+
```

</FnRow>

<FnRow name="ST_Collect(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Every row as one geometry collection. PostGIS returns a multi type for one input type.">

```sql
SELECT ST_AsText(ST_Collect(geom)) AS result
FROM (VALUES ('POINT(0 0)'), ('POINT(1 1)'), ('LINESTRING(0 0, 4 3)')) AS t(geom)
```

```text
+---------------------------------------------------------------+
| result                                                        |
+---------------------------------------------------------------+
| GEOMETRYCOLLECTION(POINT(0 0),POINT(1 1),LINESTRING(0 0,4 3)) |
+---------------------------------------------------------------+
```

</FnRow>

<FnRow name="ST_MemUnion(geom)" args="`geom` GEOMETRY" returns="`GEOMETRY`" desc="Union of every row. **PostGIS also calls this `ST_Union`.**">

```sql
SELECT ST_AsText(ST_MemUnion(geom)) AS result
FROM (VALUES ('POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))'),
             ('POLYGON((1 1, 3 1, 3 3, 1 3, 1 1))')) AS t(geom)
```

```text
+-------------------------------------------------------+
| result                                                |
+-------------------------------------------------------+
| MULTIPOLYGON(((0 2,0 0,2 0,2 1,3 1,3 3,1 3,1 2,0 2))) |
+-------------------------------------------------------+
```

</FnRow>

</FnTable>

Read the box of `ST_Extent` with the four ordinate accessors:

```sql
SELECT ST_XMin(ST_Extent(ST_Point(longitude, latitude))) AS west,
       ST_XMax(ST_Extent(ST_Point(longitude, latitude))) AS east,
       ST_YMin(ST_Extent(ST_Point(longitude, latitude))) AS south,
       ST_YMax(ST_Extent(ST_Point(longitude, latitude))) AS north
FROM read_parquet(['obs/*.parquet'])
```

## Window functions

Both cluster functions read every row of a partition at once. PostGIS defines them as window
functions, and so does Beacon. Each one needs `OVER ()`.

<FnTable>

<FnRow name="ST_ClusterKMeans(geom, k)" args="`geom` GEOMETRY, `k` INTEGER" returns="`INTEGER`" desc="Group the rows into `k` clusters. A fixed seed gives the same groups, but the cluster numbers can change from one run to the next. There is no `max_radius` argument.">

```sql
SELECT count(DISTINCT cluster) AS clusters
FROM (SELECT ST_ClusterKMeans(ST_Point(longitude, latitude), 2) OVER () AS cluster
      FROM (SELECT DISTINCT platform_code, longitude, latitude FROM ocean_profiles))
```

```text
+----------+
| clusters |
+----------+
| 2        |
+----------+
```

The platforms 6900001 and 6900002 share one cluster. The platform 6900003 gets the other cluster.

</FnRow>

<FnRow name="ST_ClusterDBSCAN(geom, eps, min)" args="`geom` GEOMETRY, `eps` DOUBLE, `min` INTEGER" returns="`INTEGER`" desc="Group the rows by density. Noise returns `NULL`.">

```sql
SELECT count(DISTINCT cluster) AS clusters, count(*) - count(cluster) AS noise
FROM (SELECT ST_ClusterDBSCAN(ST_Point(longitude, latitude), 2.0, 2) OVER () AS cluster
      FROM (SELECT DISTINCT platform_code, longitude, latitude FROM ocean_profiles))
```

```text
+----------+-------+
| clusters | noise |
+----------+-------+
| 3        | 0     |
+----------+-------+
```

The cluster numbers can change from one run to the next, so the example counts the clusters.
Each platform of the sample data gets its own cluster.

</FnRow>

</FnTable>

Both functions cluster the centroids. PostGIS uses the whole geometry, so a large geometry can give
another answer.

```sql
SELECT platform,
       ST_ClusterKMeans(ST_Point(longitude, latitude), 5) OVER () AS cluster
FROM read_parquet(['obs/*.parquet'])
```

## Reprojection

<FnTable>

<FnRow name="ST_Transform(geom, srid)" args="`geom` GEOMETRY, `srid` INTEGER constant" returns="`GEOMETRY`" desc="Reproject a geometry to the target `srid`.">

```sql
SELECT ST_AsText(ST_Transform(ST_SetSRID(ST_Point(4.9, 52.37), 4326), 3035)) AS result
```

```text
+--------------------------------------------+
| result                                     |
+--------------------------------------------+
| POINT(3973961.568715174 3263333.435973946) |
+--------------------------------------------+
```

The Beacon server gave this result. The `beacondb` package has no `ST_Transform`.

</FnRow>

</FnTable>

The source system comes from the column metadata. Set it first when the file states none:

```sql
SELECT ST_AsText(ST_Transform(ST_SetSRID(ST_Point(longitude, latitude), 4326), 3035)) AS point
FROM read_parquet(['obs/*.parquet'])
```

The function takes an EPSG code, not a PROJ string.

`ST_Transform` links [PROJ](https://proj.org), a C++ library, and a standard Beacon build ships it.
The `beacondb` Python package has no `ST_Transform`. Use the Beacon server to reproject.
A build from source therefore needs PROJ 9.6.2 or later:

```bash
sudo apt-get install -y libproj-dev pkg-config   # Debian and Ubuntu
brew install proj pkg-config                     # macOS
```

Two build options cover a machine without PROJ. `--features spatial-proj-bundled` builds PROJ from
source. `--no-default-features` drops `ST_Transform`, and the other 122 functions stay.

## Differences from PostGIS

Four rules explain most of the differences. Each table above marks the rest per function.

- **The coordinate reference system belongs to the column.** GeoArrow holds it once, in the column
  metadata. `ST_SRID` therefore returns one value for every row, and `ST_SetSRID` needs a constant.
  One PostGIS column can hold rows in different systems. A Beacon column cannot.
- **A constant argument stays constant.** A radius, a pattern, an SRID or a matrix drives a setup
  step per batch. A column in that position gives an error at plan time.
- **A row that does not fit returns `NULL`.** PostGIS raises an error for a wrong geometry type. One
  bad row does not stop a query here. A wrong static type is still an error at plan time.
- **A plain column reads by its type.** A `VARCHAR` column reads as WKT. A `VARBINARY` column reads
  as WKB. One surprise follows: `ST_AsText` on any text column returns that text. Pass such a column
  through `ST_GeomFromText` to check the parse step.

## Functions that are absent

| Area | PostGIS functions | Reason |
| ---- | ----------------- | ------ |
| Geography type | every `geography` overload | It needs a second type and a spherical algorithm set. |
| Edits | `ST_Snap`, `ST_Node`, `ST_Split`, `ST_LineMerge`, `ST_LineSubstring`, `ST_Subdivide` | The library behind these functions has no equivalent. |
| 3D | `ST_3DDistance`, `ST_3DIntersects`, `ST_3DLength` and the rest | That library is two-dimensional. |
| Other output | `ST_AsGML`, `ST_AsKML`, `ST_AsSVG`, `ST_AsMVT` | Beacon needs a writer per format. |
| Simplification | `ST_SimplifyPreserveTopology` | No topology-safe simplification exists there. |
| Set output | `ST_DumpPoints`, `ST_DumpRings` | These have the shape of `ST_Dump`. `ST_Points` covers the common use. |

:::note
`SHOW FUNCTIONS` lists 10 of these functions. It reads `information_schema.parameters`, and a
function that accepts any argument type states no argument types. Such a function gets no row
there. Every function on this page runs, listed or not. Use this page as the reference. See
[datafusion-spatial#1](https://github.com/robinskil/datafusion-spatial/issues/1).
:::

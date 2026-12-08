---
description: The SQL functions of Beacon. For each function, the type of each argument, the return type and an example with its real result.
aside: false
pageClass: wide-reference
---

# Function Reference

The SQL runtime of Beacon gives three families of functions:

1. **DataFusion built-ins**: Beacon takes the full scalar and aggregate function
   library of Apache DataFusion. The tables below hold a selection. For the full
   list, see the DataFusion
   [scalar](https://datafusion.apache.org/user-guide/sql/scalar_functions.html)
   and [aggregate](https://datafusion.apache.org/user-guide/sql/aggregate_functions.html)
   references.
2. **[Beacon-specific functions](#beacon-specific-functions)**: Beacon adds these
   functions for type conversion and vocabulary mapping. Those sections hold the
   full list.
3. **[Spatial functions](/docs/2.1.0/sql/spatial-functions)**: 123 functions
   with PostGIS names, over a geometry that `ST_Point` builds from coordinate
   columns. Its own chapter holds the full list.

## DataFusion built-in functions (inherited)

This is a selection of the DataFusion library. Every function in the DataFusion
reference works, also the functions that this page does not list.

Each table gives the type of each argument and the return type. Select a function name to show
an example query and its result. Select **Show all examples** to open all rows of a table.
BeaconDB 2.1.0-rc.4 gave each result. The aggregate examples run over the `ocean_profiles` table
of the [sample data](/docs/2.1.0/sql/sample-data).

| Type | Meaning |
| ---- | ------- |
| `NUMBER` | Any integer or float type |
| `INTEGER`, `BIGINT` | A 32 bit or a 64 bit integer. A smaller integer also works |
| `DOUBLE` | A 64 bit float. An integer also works |
| `VARCHAR` | Text |
| `VARBINARY` | Bytes |
| `BOOLEAN` | `true` or `false` |
| `TIMESTAMP`, `DATE`, `TIME`, `INTERVAL` | A point in time, a day, a time of day, a duration |
| `ANY` | Any type |

`[ ]` marks an optional argument. A float result shows at most 6 decimals.

### Aggregate functions

<FnTable>

<FnRow name="COUNT(*)" args="none" returns="`BIGINT`" desc="Number of rows">

```sql
SELECT COUNT(*) AS result
FROM ocean_profiles
```

```text
+--------+
| result |
+--------+
| 12     |
+--------+
```

</FnRow>

<FnRow name="COUNT(col)" args="`col` ANY" returns="`BIGINT`" desc="Number of non-NULL values">

```sql
SELECT COUNT(temperature) AS result
FROM ocean_profiles
```

```text
+--------+
| result |
+--------+
| 11     |
+--------+
```

</FnRow>

<FnRow name="SUM(col)" args="`col` NUMBER" returns="`BIGINT` for integers, `DOUBLE` for floats" desc="Sum">

```sql
SELECT SUM(depth) AS result
FROM ocean_profiles
```

```text
+--------+
| result |
+--------+
| 1530.0 |
+--------+
```

</FnRow>

<FnRow name="AVG(col)" args="`col` NUMBER" returns="`DOUBLE`" desc="Mean">

```sql
SELECT AVG(temperature) AS result
FROM ocean_profiles
```

```text
+-----------+
| result    |
+-----------+
| 12.027273 |
+-----------+
```

</FnRow>

<FnRow name="MIN(col)" args="`col` ANY" returns="same as `col`" desc="Minimum">

```sql
SELECT MIN(temperature) AS result
FROM ocean_profiles
```

```text
+--------+
| result |
+--------+
| 8.1    |
+--------+
```

</FnRow>

<FnRow name="MAX(col)" args="`col` ANY" returns="same as `col`" desc="Maximum">

```sql
SELECT MAX(temperature) AS result
FROM ocean_profiles
```

```text
+--------+
| result |
+--------+
| 18.9   |
+--------+
```

</FnRow>

<FnRow name="STDDEV(col)" args="`col` NUMBER" returns="`DOUBLE`" desc="Sample standard deviation">

```sql
SELECT STDDEV(temperature) AS result
FROM ocean_profiles
```

```text
+----------+
| result   |
+----------+
| 3.479106 |
+----------+
```

</FnRow>

<FnRow name="stddev_pop(col)" args="`col` NUMBER" returns="`DOUBLE`" desc="Population standard deviation">

```sql
SELECT stddev_pop(temperature) AS result
FROM ocean_profiles
```

```text
+----------+
| result   |
+----------+
| 3.317198 |
+----------+
```

</FnRow>

<FnRow name="var(col)" args="`col` NUMBER" returns="`DOUBLE`" desc="Sample variance. `var_samp` is an alias">

```sql
SELECT var(temperature) AS result
FROM ocean_profiles
```

```text
+-----------+
| result    |
+-----------+
| 12.104182 |
+-----------+
```

</FnRow>

<FnRow name="var_pop(col)" args="`col` NUMBER" returns="`DOUBLE`" desc="Population variance">

```sql
SELECT var_pop(temperature) AS result
FROM ocean_profiles
```

```text
+-----------+
| result    |
+-----------+
| 11.003802 |
+-----------+
```

</FnRow>

<FnRow name="MEDIAN(col)" args="`col` NUMBER" returns="same as `col`" desc="Median">

```sql
SELECT MEDIAN(temperature) AS result
FROM ocean_profiles
```

```text
+--------+
| result |
+--------+
| 11.2   |
+--------+
```

</FnRow>

<FnRow name="APPROX_PERCENTILE_CONT(col, p)" args="`col` NUMBER, `p` DOUBLE from 0 to 1" returns="same as `col`" desc="Approximate percentile">

```sql
SELECT APPROX_PERCENTILE_CONT(temperature, 0.9) AS result
FROM ocean_profiles
```

```text
+--------+
| result |
+--------+
| 17.04  |
+--------+
```

</FnRow>

</FnTable>

### Math functions

<FnTable>

<FnRow name="abs(x)" args="`x` NUMBER" returns="same as `x`" desc="Absolute value">

```sql
SELECT abs(-3.5) AS result
```

```text
+--------+
| result |
+--------+
| 3.5    |
+--------+
```

</FnRow>

<FnRow name="acos(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Inverse cosine, in radians">

```sql
SELECT acos(0.5) AS result
```

```text
+----------+
| result   |
+----------+
| 1.047198 |
+----------+
```

</FnRow>

<FnRow name="acosh(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Inverse hyperbolic cosine">

```sql
SELECT acosh(2.0) AS result
```

```text
+----------+
| result   |
+----------+
| 1.316958 |
+----------+
```

</FnRow>

<FnRow name="asin(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Inverse sine, in radians">

```sql
SELECT asin(0.5) AS result
```

```text
+----------+
| result   |
+----------+
| 0.523599 |
+----------+
```

</FnRow>

<FnRow name="asinh(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Inverse hyperbolic sine">

```sql
SELECT asinh(1.0) AS result
```

```text
+----------+
| result   |
+----------+
| 0.881374 |
+----------+
```

</FnRow>

<FnRow name="atan(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Inverse tangent, in radians">

```sql
SELECT atan(1.0) AS result
```

```text
+----------+
| result   |
+----------+
| 0.785398 |
+----------+
```

</FnRow>

<FnRow name="atan2(y, x)" args="`y` DOUBLE, `x` DOUBLE" returns="`DOUBLE`" desc="Arc tangent of `y / x`, in radians">

```sql
SELECT atan2(1.0, 1.0) AS result
```

```text
+----------+
| result   |
+----------+
| 0.785398 |
+----------+
```

</FnRow>

<FnRow name="atanh(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Inverse hyperbolic tangent">

```sql
SELECT atanh(0.5) AS result
```

```text
+----------+
| result   |
+----------+
| 0.549306 |
+----------+
```

</FnRow>

<FnRow name="cbrt(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Cube root">

```sql
SELECT cbrt(27.0) AS result
```

```text
+--------+
| result |
+--------+
| 3.0    |
+--------+
```

</FnRow>

<FnRow name="ceil(x)" args="`x` NUMBER" returns="`DOUBLE`" desc="Round up to the next integer">

```sql
SELECT ceil(4.2) AS result
```

```text
+--------+
| result |
+--------+
| 5.0    |
+--------+
```

</FnRow>

<FnRow name="cos(x)" args="`x` DOUBLE, in radians" returns="`DOUBLE`" desc="Cosine">

```sql
SELECT cos(0.0) AS result
```

```text
+--------+
| result |
+--------+
| 1.0    |
+--------+
```

</FnRow>

<FnRow name="cosh(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Hyperbolic cosine">

```sql
SELECT cosh(0.0) AS result
```

```text
+--------+
| result |
+--------+
| 1.0    |
+--------+
```

</FnRow>

<FnRow name="cot(x)" args="`x` DOUBLE, in radians" returns="`DOUBLE`" desc="Cotangent">

```sql
SELECT cot(1.0) AS result
```

```text
+----------+
| result   |
+----------+
| 0.642093 |
+----------+
```

</FnRow>

<FnRow name="degrees(x)" args="`x` DOUBLE, in radians" returns="`DOUBLE`" desc="Radians to degrees">

```sql
SELECT degrees(pi()) AS result
```

```text
+--------+
| result |
+--------+
| 180.0  |
+--------+
```

</FnRow>

<FnRow name="exp(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="`e` to the power `x`">

```sql
SELECT exp(1.0) AS result
```

```text
+----------+
| result   |
+----------+
| 2.718282 |
+----------+
```

</FnRow>

<FnRow name="factorial(x)" args="`x` BIGINT" returns="`BIGINT`" desc="Factorial. Returns 1 for a value below 2">

```sql
SELECT factorial(5) AS result
```

```text
+--------+
| result |
+--------+
| 120    |
+--------+
```

</FnRow>

<FnRow name="floor(x)" args="`x` NUMBER" returns="`DOUBLE`" desc="Round down to the next integer">

```sql
SELECT floor(4.8) AS result
```

```text
+--------+
| result |
+--------+
| 4.0    |
+--------+
```

</FnRow>

<FnRow name="gcd(x, y)" args="`x` BIGINT, `y` BIGINT" returns="`BIGINT`" desc="Greatest common divisor">

```sql
SELECT gcd(12, 18) AS result
```

```text
+--------+
| result |
+--------+
| 6      |
+--------+
```

</FnRow>

<FnRow name="isnan(x)" args="`x` DOUBLE" returns="`BOOLEAN`" desc="`true` if `x` is `NaN`">

```sql
SELECT isnan(CAST('NaN' AS DOUBLE)) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="iszero(x)" args="`x` DOUBLE" returns="`BOOLEAN`" desc="`true` if `x` is `+0.0` or `-0.0`">

```sql
SELECT iszero(-0.0) AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="lcm(x, y)" args="`x` BIGINT, `y` BIGINT" returns="`BIGINT`" desc="Least common multiple">

```sql
SELECT lcm(4, 6) AS result
```

```text
+--------+
| result |
+--------+
| 12     |
+--------+
```

</FnRow>

<FnRow name="ln(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Natural logarithm">

```sql
SELECT ln(exp(2.0)) AS result
```

```text
+--------+
| result |
+--------+
| 2.0    |
+--------+
```

</FnRow>

<FnRow name="log(base, x)" args="`base` DOUBLE, `x` DOUBLE" returns="`DOUBLE`" desc="Logarithm with the base `base`">

```sql
SELECT log(2.0, 8.0) AS result
```

```text
+--------+
| result |
+--------+
| 3.0    |
+--------+
```

</FnRow>

<FnRow name="log(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Base-10 logarithm (one-argument form)">

```sql
SELECT log(100.0) AS result
```

```text
+--------+
| result |
+--------+
| 2.0    |
+--------+
```

</FnRow>

<FnRow name="log10(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Base-10 logarithm">

```sql
SELECT log10(1000.0) AS result
```

```text
+--------+
| result |
+--------+
| 3.0    |
+--------+
```

</FnRow>

<FnRow name="log2(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Base-2 logarithm">

```sql
SELECT log2(8.0) AS result
```

```text
+--------+
| result |
+--------+
| 3.0    |
+--------+
```

</FnRow>

<FnRow name="nanvl(x, fallback)" args="`x` DOUBLE, `fallback` DOUBLE" returns="`DOUBLE`" desc="`x` if `x` is not `NaN`, else `fallback`">

```sql
SELECT nanvl(CAST('NaN' AS DOUBLE), 0.0) AS result
```

```text
+--------+
| result |
+--------+
| 0.0    |
+--------+
```

</FnRow>

<FnRow name="pi()" args="none" returns="`DOUBLE`" desc="The value of π">

```sql
SELECT pi() AS result
```

```text
+----------+
| result   |
+----------+
| 3.141593 |
+----------+
```

</FnRow>

<FnRow name="pow(base, exp)" args="`base` NUMBER, `exp` NUMBER" returns="`DOUBLE`" desc="Alias for `power`">

```sql
SELECT pow(2.0, 10.0) AS result
```

```text
+--------+
| result |
+--------+
| 1024.0 |
+--------+
```

</FnRow>

<FnRow name="power(base, exp)" args="`base` NUMBER, `exp` NUMBER" returns="`DOUBLE`" desc="`base` to the power `exp`">

```sql
SELECT power(2.0, 0.5) AS result
```

```text
+----------+
| result   |
+----------+
| 1.414214 |
+----------+
```

</FnRow>

<FnRow name="radians(x)" args="`x` DOUBLE, in degrees" returns="`DOUBLE`" desc="Degrees to radians">

```sql
SELECT radians(180.0) AS result
```

```text
+----------+
| result   |
+----------+
| 3.141593 |
+----------+
```

</FnRow>

<FnRow name="random()" args="none" returns="`DOUBLE`" desc="A random value from 0 up to 1">

```sql
SELECT random() AS result
```

No fixed result: a new value for each row.

</FnRow>

<FnRow name="round(x[, d])" args="`x` NUMBER, `d` INTEGER (default 0)" returns="same as `x`" desc="Round to `d` decimal places">

```sql
SELECT round(3.14159, 2) AS result
```

```text
+--------+
| result |
+--------+
| 3.14   |
+--------+
```

</FnRow>

<FnRow name="signum(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Sign of `x`: -1, 0 or 1">

```sql
SELECT signum(-7.5) AS result
```

```text
+--------+
| result |
+--------+
| -1.0   |
+--------+
```

</FnRow>

<FnRow name="sin(x)" args="`x` DOUBLE, in radians" returns="`DOUBLE`" desc="Sine">

```sql
SELECT sin(pi() / 2) AS result
```

```text
+--------+
| result |
+--------+
| 1.0    |
+--------+
```

</FnRow>

<FnRow name="sinh(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Hyperbolic sine">

```sql
SELECT sinh(1.0) AS result
```

```text
+----------+
| result   |
+----------+
| 1.175201 |
+----------+
```

</FnRow>

<FnRow name="sqrt(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Square root">

```sql
SELECT sqrt(16.0) AS result
```

```text
+--------+
| result |
+--------+
| 4.0    |
+--------+
```

</FnRow>

<FnRow name="tan(x)" args="`x` DOUBLE, in radians" returns="`DOUBLE`" desc="Tangent">

```sql
SELECT tan(pi() / 4) AS result
```

```text
+--------+
| result |
+--------+
| 1.0    |
+--------+
```

</FnRow>

<FnRow name="tanh(x)" args="`x` DOUBLE" returns="`DOUBLE`" desc="Hyperbolic tangent">

```sql
SELECT tanh(1.0) AS result
```

```text
+----------+
| result   |
+----------+
| 0.761594 |
+----------+
```

</FnRow>

<FnRow name="trunc(x[, d])" args="`x` NUMBER, `d` INTEGER (default 0)" returns="`DOUBLE`" desc="Cut to `d` decimal places">

```sql
SELECT trunc(3.789, 1) AS result
```

```text
+--------+
| result |
+--------+
| 3.7    |
+--------+
```

</FnRow>

</FnTable>

### String functions

<FnTable>

<FnRow name="ascii(s)" args="`s` VARCHAR" returns="`INTEGER`" desc="Unicode value of the first character">

```sql
SELECT ascii('A') AS result
```

```text
+--------+
| result |
+--------+
| 65     |
+--------+
```

</FnRow>

<FnRow name="bit_length(s)" args="`s` VARCHAR" returns="`INTEGER`" desc="Length in bits">

```sql
SELECT bit_length('abc') AS result
```

```text
+--------+
| result |
+--------+
| 24     |
+--------+
```

</FnRow>

<FnRow name="btrim(s[, chars])" args="`s` VARCHAR, `chars` VARCHAR (default: space)" returns="`VARCHAR`" desc="Remove `chars` from both ends">

```sql
SELECT btrim('xxabcxx', 'x') AS result
```

```text
+--------+
| result |
+--------+
| abc    |
+--------+
```

</FnRow>

<FnRow name="char_length(s)" args="`s` VARCHAR" returns="`INTEGER`" desc="Alias for `character_length`">

```sql
SELECT char_length('ocean') AS result
```

```text
+--------+
| result |
+--------+
| 5      |
+--------+
```

</FnRow>

<FnRow name="character_length(s)" args="`s` VARCHAR" returns="`INTEGER`" desc="Number of characters">

```sql
SELECT character_length('Zürich') AS result
```

```text
+--------+
| result |
+--------+
| 6      |
+--------+
```

</FnRow>

<FnRow name="chr(n)" args="`n` BIGINT" returns="`VARCHAR`" desc="Character with the Unicode value `n`">

```sql
SELECT chr(65) AS result
```

```text
+--------+
| result |
+--------+
| A      |
+--------+
```

</FnRow>

<FnRow name="concat(s1, s2, …)" args="`s1`, `s2`, … ANY" returns="`VARCHAR`" desc="Join the values. Skips `NULL`">

```sql
SELECT concat('CTD', '-', 42) AS result
```

```text
+--------+
| result |
+--------+
| CTD-42 |
+--------+
```

</FnRow>

<FnRow name="concat_ws(sep, s1, s2, …)" args="`sep` VARCHAR, `s1`, `s2`, … ANY" returns="`VARCHAR`" desc="Join the values with `sep`">

```sql
SELECT concat_ws('/', 'ctd', '2024', 'cast.nc') AS result
```

```text
+------------------+
| result           |
+------------------+
| ctd/2024/cast.nc |
+------------------+
```

</FnRow>

<FnRow name="contains(s, substr)" args="`s` VARCHAR, `substr` VARCHAR" returns="`BOOLEAN`" desc="`true` if `s` contains `substr`">

```sql
SELECT contains('seawater', 'wat') AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="ends_with(s, suffix)" args="`s` VARCHAR, `suffix` VARCHAR" returns="`BOOLEAN`" desc="`true` if `s` ends with `suffix`">

```sql
SELECT ends_with('cast_001.nc', '.nc') AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="find_in_set(s, list)" args="`s` VARCHAR, `list` VARCHAR, comma-separated" returns="`INTEGER`" desc="Position of `s` in `list`, from 1. 0 if not found">

```sql
SELECT find_in_set('b', 'a,b,c') AS result
```

```text
+--------+
| result |
+--------+
| 2      |
+--------+
```

</FnRow>

<FnRow name="initcap(s)" args="`s` VARCHAR" returns="`VARCHAR`" desc="Upper case first letter of each word">

```sql
SELECT initcap('north sea') AS result
```

```text
+-----------+
| result    |
+-----------+
| North Sea |
+-----------+
```

</FnRow>

<FnRow name="instr(s, substr)" args="`s` VARCHAR, `substr` VARCHAR" returns="`INTEGER`" desc="Alias for `strpos`">

```sql
SELECT instr('seawater', 'water') AS result
```

```text
+--------+
| result |
+--------+
| 4      |
+--------+
```

</FnRow>

<FnRow name="left(s, n)" args="`s` VARCHAR, `n` BIGINT" returns="`VARCHAR`" desc="First `n` characters">

```sql
SELECT left('6900001', 2) AS result
```

```text
+--------+
| result |
+--------+
| 69     |
+--------+
```

</FnRow>

<FnRow name="length(s)" args="`s` VARCHAR" returns="`INTEGER`" desc="Alias for `character_length`">

```sql
SELECT length('ocean') AS result
```

```text
+--------+
| result |
+--------+
| 5      |
+--------+
```

</FnRow>

<FnRow name="levenshtein(s1, s2)" args="`s1` VARCHAR, `s2` VARCHAR" returns="`INTEGER`" desc="Edit distance between two strings">

```sql
SELECT levenshtein('kitten', 'sitting') AS result
```

```text
+--------+
| result |
+--------+
| 3      |
+--------+
```

</FnRow>

<FnRow name="lower(s)" args="`s` VARCHAR" returns="`VARCHAR`" desc="Lower case">

```sql
SELECT lower('CTD') AS result
```

```text
+--------+
| result |
+--------+
| ctd    |
+--------+
```

</FnRow>

<FnRow name="lpad(s, n[, pad])" args="`s` VARCHAR, `n` BIGINT, `pad` VARCHAR (default: space)" returns="`VARCHAR`" desc="Pad on the left to length `n`">

```sql
SELECT lpad('7', 3, '0') AS result
```

```text
+--------+
| result |
+--------+
| 007    |
+--------+
```

</FnRow>

<FnRow name="ltrim(s[, chars])" args="`s` VARCHAR, `chars` VARCHAR (default: space)" returns="`VARCHAR`" desc="Remove `chars` from the start">

```sql
SELECT ltrim('007', '0') AS result
```

```text
+--------+
| result |
+--------+
| 7      |
+--------+
```

</FnRow>

<FnRow name="octet_length(s)" args="`s` VARCHAR" returns="`INTEGER`" desc="Length in bytes">

```sql
SELECT octet_length('Zürich') AS result
```

```text
+--------+
| result |
+--------+
| 7      |
+--------+
```

</FnRow>

<FnRow name="overlay(s PLACING repl FROM pos [FOR len])" args="`s` VARCHAR, `repl` VARCHAR, `pos` BIGINT, `len` BIGINT" returns="`VARCHAR`" desc="Replace `len` characters at `pos` with `repl`">

```sql
SELECT overlay('Txxxs' PLACING 'hom' FROM 2 FOR 3) AS result
```

```text
+--------+
| result |
+--------+
| Thoms  |
+--------+
```

</FnRow>

<FnRow name="position(substr IN s)" args="`substr` VARCHAR, `s` VARCHAR" returns="`INTEGER`" desc="Alias for `strpos`">

```sql
SELECT position('water' IN 'seawater') AS result
```

```text
+--------+
| result |
+--------+
| 4      |
+--------+
```

</FnRow>

<FnRow name="repeat(s, n)" args="`s` VARCHAR, `n` BIGINT" returns="`VARCHAR`" desc="Repeat `s` `n` times">

```sql
SELECT repeat('ab', 3) AS result
```

```text
+--------+
| result |
+--------+
| ababab |
+--------+
```

</FnRow>

<FnRow name="replace(s, from, to)" args="`s` VARCHAR, `from` VARCHAR, `to` VARCHAR" returns="`VARCHAR`" desc="Replace each `from` with `to`">

```sql
SELECT replace('sea_water_temp', '_', ' ') AS result
```

```text
+----------------+
| result         |
+----------------+
| sea water temp |
+----------------+
```

</FnRow>

<FnRow name="reverse(s)" args="`s` VARCHAR" returns="`VARCHAR`" desc="Reverse the characters">

```sql
SELECT reverse('abc') AS result
```

```text
+--------+
| result |
+--------+
| cba    |
+--------+
```

</FnRow>

<FnRow name="right(s, n)" args="`s` VARCHAR, `n` BIGINT" returns="`VARCHAR`" desc="Last `n` characters">

```sql
SELECT right('6900001', 3) AS result
```

```text
+--------+
| result |
+--------+
| 001    |
+--------+
```

</FnRow>

<FnRow name="rpad(s, n[, pad])" args="`s` VARCHAR, `n` BIGINT, `pad` VARCHAR (default: space)" returns="`VARCHAR`" desc="Pad on the right to length `n`">

```sql
SELECT rpad('ab', 5, '.') AS result
```

```text
+--------+
| result |
+--------+
| ab...  |
+--------+
```

</FnRow>

<FnRow name="rtrim(s[, chars])" args="`s` VARCHAR, `chars` VARCHAR (default: space)" returns="`VARCHAR`" desc="Remove `chars` from the end">

```sql
SELECT rtrim('cast.nc.tmp', '.tmp') AS result
```

```text
+---------+
| result  |
+---------+
| cast.nc |
+---------+
```

</FnRow>

<FnRow name="split_part(s, delim, n)" args="`s` VARCHAR, `delim` VARCHAR, `n` BIGINT" returns="`VARCHAR`" desc="Field `n` after a split of `s` on `delim`, from 1">

```sql
SELECT split_part('ctd/2024/cast.nc', '/', 2) AS result
```

```text
+--------+
| result |
+--------+
| 2024   |
+--------+
```

</FnRow>

<FnRow name="starts_with(s, prefix)" args="`s` VARCHAR, `prefix` VARCHAR" returns="`BOOLEAN`" desc="`true` if `s` starts with `prefix`">

```sql
SELECT starts_with('6900001', '69') AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="strpos(s, substr)" args="`s` VARCHAR, `substr` VARCHAR" returns="`INTEGER`" desc="Position of `substr` in `s`, from 1. 0 if not found">

```sql
SELECT strpos('seawater', 'water') AS result
```

```text
+--------+
| result |
+--------+
| 4      |
+--------+
```

</FnRow>

<FnRow name="substr(s, start[, len])" args="`s` VARCHAR, `start` BIGINT, `len` BIGINT" returns="`VARCHAR`" desc="Part of `s` from `start`, from 1">

```sql
SELECT substr('2024-06-11', 6, 2) AS result
```

```text
+--------+
| result |
+--------+
| 06     |
+--------+
```

</FnRow>

<FnRow name="substr_index(s, delim, n)" args="`s` VARCHAR, `delim` VARCHAR, `n` BIGINT" returns="`VARCHAR`" desc="Part of `s` before occurrence `n` of `delim`. A negative `n` counts from the end">

```sql
SELECT substr_index('a.b.c', '.', 2) AS result
```

```text
+--------+
| result |
+--------+
| a.b    |
+--------+
```

</FnRow>

<FnRow name="substring(s, start[, len])" args="`s` VARCHAR, `start` BIGINT, `len` BIGINT" returns="`VARCHAR`" desc="Alias for `substr`">

```sql
SELECT substring('2024-06-11', 1, 4) AS result
```

```text
+--------+
| result |
+--------+
| 2024   |
+--------+
```

</FnRow>

<FnRow name="substring_index(s, delim, n)" args="`s` VARCHAR, `delim` VARCHAR, `n` BIGINT" returns="`VARCHAR`" desc="Alias for `substr_index`">

```sql
SELECT substring_index('a.b.c', '.', -1) AS result
```

```text
+--------+
| result |
+--------+
| c      |
+--------+
```

</FnRow>

<FnRow name="to_hex(n)" args="`n` BIGINT" returns="`VARCHAR`" desc="Integer to hexadecimal text">

```sql
SELECT to_hex(255) AS result
```

```text
+--------+
| result |
+--------+
| ff     |
+--------+
```

</FnRow>

<FnRow name="translate(s, from, to)" args="`s` VARCHAR, `from` VARCHAR, `to` VARCHAR" returns="`VARCHAR`" desc="Replace each character of `from` with the character of `to` at the same position">

```sql
SELECT translate('12:30', ':', 'h') AS result
```

```text
+--------+
| result |
+--------+
| 12h30  |
+--------+
```

</FnRow>

<FnRow name="trim(s[, chars])" args="`s` VARCHAR, `chars` VARCHAR (default: space)" returns="`VARCHAR`" desc="Alias for `btrim`">

```sql
SELECT trim('  ctd  ') AS result
```

```text
+--------+
| result |
+--------+
| ctd    |
+--------+
```

</FnRow>

<FnRow name="upper(s)" args="`s` VARCHAR" returns="`VARCHAR`" desc="Upper case">

```sql
SELECT upper('ctd') AS result
```

```text
+--------+
| result |
+--------+
| CTD    |
+--------+
```

</FnRow>

<FnRow name="uuid()" args="none" returns="`VARCHAR`" desc="A random UUID version 4">

```sql
SELECT uuid() AS result
```

No fixed result: a new value for each row.

</FnRow>

</FnTable>

### Regular expression functions

<FnTable>

<FnRow name="regexp_count(s, pattern[, start, flags])" args="`s` VARCHAR, `pattern` VARCHAR, `start` BIGINT, `flags` VARCHAR" returns="`BIGINT`" desc="Number of matches of `pattern` in `s`">

```sql
SELECT regexp_count('a1b22c333', '[0-9]+') AS result
```

```text
+--------+
| result |
+--------+
| 3      |
+--------+
```

</FnRow>

<FnRow name="regexp_instr(s, pattern[, start[, n[, flags[, subexpr]]]])" args="`s` VARCHAR, `pattern` VARCHAR, `start` BIGINT, `n` BIGINT, `flags` VARCHAR, `subexpr` BIGINT" returns="`BIGINT`" desc="Position of match `n`, from 1">

```sql
SELECT regexp_instr('cast_001.nc', '[0-9]+') AS result
```

```text
+--------+
| result |
+--------+
| 6      |
+--------+
```

</FnRow>

<FnRow name="regexp_like(s, pattern[, flags])" args="`s` VARCHAR, `pattern` VARCHAR, `flags` VARCHAR" returns="`BOOLEAN`" desc="`true` if `pattern` matches `s`">

```sql
SELECT regexp_like('CTD-42', '^ctd', 'i') AS result
```

```text
+--------+
| result |
+--------+
| true   |
+--------+
```

</FnRow>

<FnRow name="regexp_match(s, pattern[, flags])" args="`s` VARCHAR, `pattern` VARCHAR, `flags` VARCHAR" returns="LIST of `VARCHAR`" desc="The capture groups of the first match">

```sql
SELECT regexp_match('float_6900003.nc', 'float_([0-9]+)') AS result
```

```text
+-------------+
| result      |
+-------------+
| ['6900003'] |
+-------------+
```

</FnRow>

<FnRow name="regexp_replace(s, pattern, replacement[, flags])" args="`s` VARCHAR, `pattern` VARCHAR, `replacement` VARCHAR, `flags` VARCHAR" returns="`VARCHAR`" desc="Replace the matches with `replacement`">

```sql
SELECT regexp_replace('a1b22c333', '[0-9]+', '#', 'g') AS result
```

```text
+--------+
| result |
+--------+
| a#b#c# |
+--------+
```

</FnRow>

</FnTable>

The common flags are `i` for a match without case, and `g` for every occurrence.

### Binary string functions

<FnTable>

<FnRow name="encode(data, format)" args="`data` VARBINARY or VARCHAR, `format` VARCHAR: `'hex'`, `'base64'` or `'escape'`" returns="`VARCHAR`" desc="Binary data to text">

```sql
SELECT encode('Beacon', 'base64') AS result
```

```text
+----------+
| result   |
+----------+
| QmVhY29u |
+----------+
```

</FnRow>

<FnRow name="decode(text, format)" args="`text` VARCHAR, `format` VARCHAR: `'hex'`, `'base64'` or `'escape'`" returns="`VARBINARY`" desc="Text back to binary data">

```sql
SELECT decode('426561636f6e', 'hex') AS result
```

The result is the 6 bytes of the text `Beacon`.

</FnRow>

</FnTable>

### Date and time functions

<FnTable>

<FnRow name="current_date()" args="none" returns="`DATE`" desc="The current date">

```sql
SELECT current_date() AS result
```

No fixed result: the date of today.

</FnRow>

<FnRow name="current_time()" args="none" returns="`TIME`" desc="The current time">

```sql
SELECT current_time() AS result
```

No fixed result: the time now.

</FnRow>

<FnRow name="current_timestamp()" args="none" returns="`TIMESTAMP` with time zone" desc="Alias for `now()`">

```sql
SELECT current_timestamp() AS result
```

No fixed result: the time now.

</FnRow>

<FnRow name="today()" args="none" returns="`DATE`" desc="Alias for `current_date()`">

```sql
SELECT today() AS result
```

No fixed result: the date of today.

</FnRow>

<FnRow name="now()" args="none" returns="`TIMESTAMP` with time zone" desc="The time at the start of the query. The same value for each row">

```sql
SELECT now() AS result
```

No fixed result: the time now.

</FnRow>

<FnRow name="date_bin(interval, ts, origin)" args="`interval` INTERVAL, `ts` TIMESTAMP, `origin` TIMESTAMP" returns="`TIMESTAMP`" desc="Start of the fixed-width bin that holds `ts`">

```sql
SELECT date_bin(INTERVAL '6 hours', TIMESTAMP '2024-06-11 14:30:00', TIMESTAMP '2024-01-01') AS result
```

```text
+---------------------+
| result              |
+---------------------+
| 2024-06-11T12:00:00 |
+---------------------+
```

</FnRow>

<FnRow name="date_trunc(precision, ts)" args="`precision` VARCHAR: `'year'`, `'month'`, `'day'`, `'hour'`, `'minute'` or `'second'`, `ts` TIMESTAMP" returns="`TIMESTAMP`" desc="Cut `ts` to `precision`">

```sql
SELECT date_trunc('month', TIMESTAMP '2024-06-11 14:30:00') AS result
```

```text
+---------------------+
| result              |
+---------------------+
| 2024-06-01T00:00:00 |
+---------------------+
```

</FnRow>

<FnRow name="datetrunc(precision, ts)" args="as `date_trunc`" returns="`TIMESTAMP`" desc="Alias for `date_trunc`">

```sql
SELECT datetrunc('day', TIMESTAMP '2024-06-11 14:30:00') AS result
```

```text
+---------------------+
| result              |
+---------------------+
| 2024-06-11T00:00:00 |
+---------------------+
```

</FnRow>

<FnRow name="date_part(part, ts)" args="`part` VARCHAR, for example `'year'` or `'doy'`, `ts` TIMESTAMP" returns="`INTEGER`" desc="One part of `ts` as a number">

```sql
SELECT date_part('doy', TIMESTAMP '2024-06-11 14:30:00') AS result
```

```text
+--------+
| result |
+--------+
| 163    |
+--------+
```

</FnRow>

<FnRow name="datepart(part, ts)" args="as `date_part`" returns="`INTEGER`" desc="Alias for `date_part`">

```sql
SELECT datepart('hour', TIMESTAMP '2024-06-11 14:30:00') AS result
```

```text
+--------+
| result |
+--------+
| 14     |
+--------+
```

</FnRow>

<FnRow name="extract(part FROM ts)" args="`part` keyword, for example `year`, `ts` TIMESTAMP" returns="`INTEGER`" desc="SQL-standard form of `date_part`">

```sql
SELECT extract(month FROM TIMESTAMP '2024-06-11 14:30:00') AS result
```

```text
+--------+
| result |
+--------+
| 6      |
+--------+
```

</FnRow>

<FnRow name="date_format(ts, fmt)" args="as `to_char`" returns="`VARCHAR`" desc="Alias for `to_char`">

```sql
SELECT date_format(TIMESTAMP '2024-06-11 14:30:00', '%Y/%m/%d') AS result
```

```text
+------------+
| result     |
+------------+
| 2024/06/11 |
+------------+
```

</FnRow>

<FnRow name="to_char(ts, fmt)" args="`ts` TIMESTAMP or DATE, `fmt` VARCHAR in [Chrono format](https://docs.rs/chrono/latest/chrono/format/strftime/index.html)" returns="`VARCHAR`" desc="Format `ts` as text">

```sql
SELECT to_char(TIMESTAMP '2024-06-11 14:30:00', '%d %b %Y %H:%M') AS result
```

```text
+-------------------+
| result            |
+-------------------+
| 11 Jun 2024 14:30 |
+-------------------+
```

</FnRow>

<FnRow name="to_date(expr[, fmt…])" args="`expr` VARCHAR or INTEGER, `fmt` VARCHAR" returns="`DATE`" desc="Parse to a date">

```sql
SELECT to_date('11/06/2024', '%d/%m/%Y') AS result
```

```text
+------------+
| result     |
+------------+
| 2024-06-11 |
+------------+
```

</FnRow>

<FnRow name="to_time(expr[, fmt…])" args="`expr` VARCHAR, `fmt` VARCHAR" returns="`TIME`" desc="Parse to a time">

```sql
SELECT to_time('14:30:05') AS result
```

```text
+----------+
| result   |
+----------+
| 14:30:05 |
+----------+
```

</FnRow>

<FnRow name="to_timestamp(expr[, fmt…])" args="`expr` VARCHAR or INTEGER (seconds), `fmt` VARCHAR" returns="`TIMESTAMP`" desc="Parse to a timestamp">

```sql
SELECT to_timestamp('2024-06-11T14:30:00') AS result
```

```text
+---------------------+
| result              |
+---------------------+
| 2024-06-11T14:30:00 |
+---------------------+
```

</FnRow>

<FnRow name="to_timestamp_seconds(expr[, fmt…])" args="`expr` VARCHAR or INTEGER, `fmt` VARCHAR" returns="`TIMESTAMP` in seconds" desc="Parse. An integer is seconds since 1970-01-01">

```sql
SELECT to_timestamp_seconds(1718116200) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| 2024-06-11T14:30:00 |
+---------------------+
```

</FnRow>

<FnRow name="to_timestamp_millis(expr[, fmt…])" args="`expr` VARCHAR or INTEGER, `fmt` VARCHAR" returns="`TIMESTAMP` in milliseconds" desc="Parse. An integer is milliseconds since 1970-01-01">

```sql
SELECT to_timestamp_millis(1718116200000) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| 2024-06-11T14:30:00 |
+---------------------+
```

</FnRow>

<FnRow name="to_timestamp_micros(expr[, fmt…])" args="`expr` VARCHAR or INTEGER, `fmt` VARCHAR" returns="`TIMESTAMP` in microseconds" desc="Parse. An integer is microseconds since 1970-01-01">

```sql
SELECT to_timestamp_micros(1718116200000000) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| 2024-06-11T14:30:00 |
+---------------------+
```

</FnRow>

<FnRow name="to_timestamp_nanos(expr[, fmt…])" args="`expr` VARCHAR or INTEGER, `fmt` VARCHAR" returns="`TIMESTAMP` in nanoseconds" desc="Parse. An integer is nanoseconds since 1970-01-01">

```sql
SELECT to_timestamp_nanos(1718116200000000000) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| 2024-06-11T14:30:00 |
+---------------------+
```

</FnRow>

<FnRow name="from_unixtime(n[, tz])" args="`n` BIGINT (seconds), `tz` VARCHAR" returns="`TIMESTAMP` in seconds" desc="Seconds since 1970-01-01 to a timestamp">

```sql
SELECT from_unixtime(1718116200) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| 2024-06-11T14:30:00 |
+---------------------+
```

</FnRow>

<FnRow name="to_unixtime(ts)" args="`ts` TIMESTAMP, DATE or VARCHAR" returns="`BIGINT`" desc="Timestamp to seconds since 1970-01-01">

```sql
SELECT to_unixtime(TIMESTAMP '2024-06-11 14:30:00') AS result
```

```text
+------------+
| result     |
+------------+
| 1718116200 |
+------------+
```

</FnRow>

<FnRow name="to_local_time(ts)" args="`ts` TIMESTAMP with time zone" returns="`TIMESTAMP`" desc="Remove the time zone and keep the local time">

```sql
SELECT to_local_time(arrow_cast('2024-06-11T12:30:00Z', 'Timestamp(Nanosecond, Some("Europe/Amsterdam"))')) AS result
```

```text
+---------------------+
| result              |
+---------------------+
| 2024-06-11T14:30:00 |
+---------------------+
```

</FnRow>

<FnRow name="make_date(y, m, d)" args="`y`, `m`, `d` INTEGER" returns="`DATE`" desc="A date from year, month and day">

```sql
SELECT make_date(2024, 6, 11) AS result
```

```text
+------------+
| result     |
+------------+
| 2024-06-11 |
+------------+
```

</FnRow>

<FnRow name="make_time(h, min, s)" args="`h`, `min`, `s` INTEGER" returns="`TIME`" desc="A time from hour, minute and second">

```sql
SELECT make_time(14, 30, 0) AS result
```

```text
+----------+
| result   |
+----------+
| 14:30:00 |
+----------+
```

</FnRow>

</FnTable>

The examples on this page use the [sample data](/docs/2.1.0/sql/sample-data). For
`DATE_TRUNC`, see [GROUP BY](/docs/2.1.0/sql/group-by).

```sql
-- Extract the year
SELECT EXTRACT(year FROM time) AS year, COUNT(*) AS n
FROM ocean_profiles
GROUP BY year
ORDER BY year
```

```text
+------+----+
| year | n  |
+------+----+
| 2023 | 2  |
| 2024 | 10 |
+------+----+
```

```sql
-- Fixed-width 6-hour bins
SELECT DATE_BIN(INTERVAL '6 hours', time, '2024-01-01') AS bin, COUNT(*) AS n
FROM ocean_profiles
WHERE time >= '2024-06-01'
GROUP BY bin
ORDER BY bin
```

```text
+---------------------+---+
| bin                 | n |
+---------------------+---+
| 2024-06-11T12:00:00 | 2 |
| 2024-06-20T06:00:00 | 2 |
| 2024-06-28T06:00:00 | 2 |
+---------------------+---+
```

### Conditional expressions

<FnTable>

<FnRow name="coalesce(e1, e2, …)" args="`e1`, `e2`, … of one type" returns="the type of the arguments" desc="First non-NULL argument">

```sql
SELECT coalesce(NULL, 3.5, 7.0) AS result
```

```text
+--------+
| result |
+--------+
| 3.5    |
+--------+
```

</FnRow>

<FnRow name="nullif(e1, e2)" args="`e1`, `e2` of one type" returns="the type of `e1`" desc="`NULL` if `e1 = e2`, else `e1`">

```sql
SELECT nullif(-999.0, -999.0) AS result
```

```text
+--------+
| result |
+--------+
| NULL   |
+--------+
```

</FnRow>

<FnRow name="greatest(e1, e2, …)" args="`e1`, `e2`, … of one type" returns="the type of the arguments" desc="Largest value">

```sql
SELECT greatest(3, 9, 4) AS result
```

```text
+--------+
| result |
+--------+
| 9      |
+--------+
```

</FnRow>

<FnRow name="least(e1, e2, …)" args="`e1`, `e2`, … of one type" returns="the type of the arguments" desc="Smallest value">

```sql
SELECT least(3, 9, 4) AS result
```

```text
+--------+
| result |
+--------+
| 3      |
+--------+
```

</FnRow>

<FnRow name="nvl(e1, e2)" args="`e1`, `e2` of one type" returns="the type of the arguments" desc="`e2` if `e1` is `NULL`, else `e1`">

```sql
SELECT nvl(NULL, 'unknown') AS result
```

```text
+---------+
| result  |
+---------+
| unknown |
+---------+
```

</FnRow>

<FnRow name="nvl2(e1, e2, e3)" args="`e1` ANY, `e2`, `e3` of one type" returns="the type of `e2`" desc="`e2` if `e1` is not `NULL`, else `e3`">

```sql
SELECT nvl2(NULL, 'has value', 'no value') AS result
```

```text
+----------+
| result   |
+----------+
| no value |
+----------+
```

</FnRow>

<FnRow name="ifnull(e1, e2)" args="as `nvl`" returns="the type of the arguments" desc="Alias for `nvl`">

```sql
SELECT ifnull(NULL, 0) AS result
```

```text
+--------+
| result |
+--------+
| 0      |
+--------+
```

</FnRow>

</FnTable>

```sql
-- CASE WHEN
SELECT
    time,
    temperature,
    CASE
        WHEN temperature < 10 THEN 'cold'
        WHEN temperature < 15 THEN 'cool'
        ELSE 'warm'
    END AS temp_class
FROM ocean_profiles
WHERE depth = 5
ORDER BY time
LIMIT 3
```

```text
+---------------------+-------------+------------+
| time                | temperature | temp_class |
+---------------------+-------------+------------+
| 2023-11-05T08:00:00 | 16.3        | warm       |
| 2024-03-02T14:00:00 | 9.1         | cold       |
| 2024-03-14T10:00:00 | 8.4         | cold       |
+---------------------+-------------+------------+
```

```sql
-- First non-NULL, and mask a sentinel value
SELECT
    depth,
    temperature,
    COALESCE(temperature, salinity) AS first_value,
    quality_flag,
    NULLIF(quality_flag, 9)          AS qc_flag
FROM ocean_profiles
WHERE platform_code = '6900002'
ORDER BY time, depth
```

```text
+-------+-------------+-------------+--------------+---------+
| depth | temperature | first_value | quality_flag | qc_flag |
+-------+-------------+-------------+--------------+---------+
| 5.0   | 9.1         | 9.1         | 1            | 1       |
| 200.0 | 9.6         | 9.6         | 1            | 1       |
| 5.0   | 12.8        | 12.8        | 1            | 1       |
| 200.0 | NULL        | 35.3        | 9            | NULL    |
+-------+-------------+-------------+--------------+---------+
```

### Casting

`CAST(x AS type)` and the short form `x::type` do the same cast:

```sql
SELECT depth, CAST(depth AS INT) AS depth_int, depth::VARCHAR AS depth_text
FROM ocean_profiles
WHERE platform_code = '6900002' AND time < '2024-04-01'
ORDER BY depth
```

```text
+-------+-----------+------------+
| depth | depth_int | depth_text |
+-------+-----------+------------+
| 5.0   | 5         | 5.0        |
| 200.0 | 200       | 200.0      |
+-------+-----------+------------+
```

### `try_arrow_cast(expr, type_str)`

This function works like `TRY_CAST`. It uses Arrow type names instead of SQL type names. It returns `NULL` if the cast fails. It raises no error.

| Argument | Type | Description |
| -------- | ---- | ----------- |
| `expr` | Any | The value to cast |
| `type_str` | `VARCHAR` | An Arrow type name, such as `'Float32'` or `'Timestamp(Microsecond, Some("UTC"))'` |

Returns the type that `type_str` names. Returns `NULL` when the cast fails.

```sql
SELECT
    try_arrow_cast('12.5', 'Float32') AS ok,
    try_arrow_cast('n/a',  'Float32') AS bad,
    try_arrow_cast('2024-03-14T10:00:00', 'Timestamp(Microsecond, Some("UTC"))') AS ts
```

```text
+------+------+---------------------------+
| ok   | bad  | ts                        |
+------+------+---------------------------+
| 12.5 | NULL | 2024-03-14T10:00:00+00:00 |
+------+------+---------------------------+
```

### `cast_int8_as_char(n)`

Reads an `Int8` value as an ASCII code. Use it for a NetCDF3 `char` variable that the file stores as `Int8`.

| Argument | Type | Description |
| -------- | ---- | ----------- |
| `n` | `TINYINT` (`Int8`) | An ASCII code |

Returns `VARCHAR`, a string of one character.

```sql
SELECT cast_int8_as_char(platform_type_code) AS platform_type
FROM ctd_profiles
```

The code `67` gives `C`:

```sql
SELECT cast_int8_as_char(arrow_cast(67, 'Int8')) AS platform_type
```

```text
+---------------+
| platform_type |
+---------------+
| C             |
+---------------+
```

---

## Beacon-specific functions

### `beacon_version()`

Gives the version of Beacon. The function takes no arguments.

Returns `VARCHAR`. A release candidate gives its full version, for example BeaconDB 2.1.0-rc.4:

```sql
SELECT beacon_version() AS version
```

```text
+------------+
| version    |
+------------+
| 2.1.0-rc.4 |
+------------+
```

### `coalesce_label(col1, 'label1', col2, 'label2', …)`

Takes a list of `(column, label)` pairs. Returns the label of the first non-null column.

| Argument | Type | Description |
| -------- | ---- | ----------- |
| `col1`, `col2`, … | Any | The columns to check, in order |
| `'label1'`, `'label2'`, … | `VARCHAR` | The label of the column before it. Each label must be a non-null string literal. |

Returns `VARCHAR`. Returns `NULL` when each column is `NULL`.

```sql
SELECT coalesce_label(
    temperature_corrected, 'corrected',
    temperature,           'raw'
) AS temp_source
FROM ocean_profiles
```

::: warning Two non-null columns give the last label
In Beacon 2.1.0, a row with more than one non-null column gets the label of the **last** non-null
column. `coalesce_label(1.0, 'a', 2.0, 'b')` gives `b`. Until a fix, use `CASE` for the first
non-null column:

```sql
CASE
    WHEN temperature_corrected IS NOT NULL THEN 'corrected'
    WHEN temperature IS NOT NULL THEN 'raw'
END AS temp_source
```
:::

---

## Geospatial functions

Beacon holds 123 spatial functions with PostGIS names: 118 scalar functions, 3 aggregate functions
and 2 window functions. The [spatial functions chapter](/docs/2.1.0/sql/spatial-functions)
lists every one of them, with its arguments and its return type.

A name is case insensitive, so `ST_Distance` and `st_distance` are the same function.

| Group | Functions | Examples |
| ----- | --------- | -------- |
| [Accessors](/docs/2.1.0/sql/spatial-functions#accessors) | 16 | `ST_X`, `ST_Y`, `ST_SRID`, `ST_GeometryType` |
| [Components](/docs/2.1.0/sql/spatial-functions#components) | 6 | `ST_StartPoint`, `ST_PointN`, `ST_GeometryN` |
| [Constructors](/docs/2.1.0/sql/spatial-functions#constructors) | 7 | `ST_Point`, `ST_MakeLine`, `ST_MakeEnvelope` |
| [Input and output](/docs/2.1.0/sql/spatial-functions#input-and-output) | 10 | `ST_AsText`, `ST_AsGeoJSON`, `ST_GeomFromText` |
| [Predicates](/docs/2.1.0/sql/spatial-functions#predicates) | 15 | `ST_Intersects`, `ST_Within`, `ST_DWithin` |
| [Measurement](/docs/2.1.0/sql/spatial-functions#measurement) | 9 | `ST_Area`, `ST_Length`, `ST_Distance` |
| [Linear reference](/docs/2.1.0/sql/spatial-functions#linear-reference) | 4 | `ST_ClosestPoint`, `ST_LineLocatePoint` |
| [Overlay](/docs/2.1.0/sql/spatial-functions#overlay) | 4 | `ST_Union`, `ST_Intersection`, `ST_Difference` |
| [Processing](/docs/2.1.0/sql/spatial-functions#processing) | 18 | `ST_Buffer`, `ST_Centroid`, `ST_Simplify` |
| [Validity](/docs/2.1.0/sql/spatial-functions#validity) | 3 | `ST_IsValid`, `ST_MakeValid` |
| [Affine](/docs/2.1.0/sql/spatial-functions#affine) | 4 | `ST_Translate`, `ST_Rotate`, `ST_Affine` |
| [Bounding box](/docs/2.1.0/sql/spatial-functions#bounding-box) | 8 | `ST_Envelope`, `ST_XMin`, `ST_YMax` |
| [Tessellation](/docs/2.1.0/sql/spatial-functions#tessellation) | 4 | `ST_DelaunayTriangles`, `ST_VoronoiPolygons` |
| [Bearings](/docs/2.1.0/sql/spatial-functions#bearings) | 2 | `ST_Azimuth`, `ST_Project` |
| [Edits](/docs/2.1.0/sql/spatial-functions#edits) | 7 | `ST_Multi`, `ST_SnapToGrid`, `ST_Dump` |
| [Aggregate functions](/docs/2.1.0/sql/spatial-functions#aggregate-functions) | 3 | `ST_Extent`, `ST_Collect`, `ST_MemUnion` |
| [Window functions](/docs/2.1.0/sql/spatial-functions#window-functions) | 2 | `ST_ClusterKMeans`, `ST_ClusterDBSCAN` |
| [Reprojection](/docs/2.1.0/sql/spatial-functions#reprojection) | 1 | `ST_Transform` |

A netCDF, Zarr, CSV or Parquet table holds coordinate columns, not geometry. `ST_Point` builds a
geometry from them, so every function above reaches every format:

```sql
SELECT count(*) AS n
FROM read_parquet(['obs/*.parquet'])
WHERE ST_Within(
    ST_Point(longitude, latitude),
    ST_GeomFromText('POLYGON ((-10 35, 40 35, 40 60, -10 60, -10 35))')
)
```

```text
+---+
| n |
+---+
| 8 |
+---+
```

The 4 rows of float `6900003`, at longitude -20, are outside the polygon.

---

## Domain mapping functions

These functions map vocabulary codes between the standards of oceanographic datasets. They cover the datasets of the BlueCloud and SeaDataNet ecosystem.

**Vocabulary abbreviations used below:**

| Code | Description |
| ---- | ----------- |
| C17 | ICES platform codes, for example ships |
| EDMO | European Directory of Marine Organisations (numeric ID) |
| L05 | SeaDataNet instrument type (broad category) |
| L06 | SeaDataNet platform type |
| L20 | SeaDataNet quality flags |
| L22 | SeaDataNet instrument type (specific model) |
| L33 | WMO XBT data types: the probe type and the depth equation (WMO code table C-3) |
| P01 | SeaDataNet parameter codes |
| P35 | EMODnet Chemistry parameter codes |
| WMO | World Meteorological Organization instrument codes |

### Physical / scientific

#### `pressure_to_depth_teos_10(pressure, latitude)`

Converts a pressure in dbar to a depth in metres. It uses the TEOS-10 formula. The function needs the latitude, because the shape of the geoid changes the result.

| Argument | Type | Description |
| -------- | ---- | ----------- |
| `pressure` | `DOUBLE` | Pressure in dbar |
| `latitude` | `DOUBLE` | Latitude in decimal degrees |

Returns `DOUBLE`, the depth in metres. A positive value goes down.

```sql
SELECT pressure_to_depth_teos_10(pressure, latitude) AS depth_m
FROM ctd_profiles
```

The sample data has no pressure column. This query uses the depth values as a pressure, to show
the conversion:

```sql
SELECT depth AS pressure_dbar, pressure_to_depth_teos_10(depth, latitude) AS depth_m
FROM ocean_profiles
WHERE platform_code = '6900003' AND time < '2024-01-01'
ORDER BY depth
```

```text
+---------------+------------+
| pressure_dbar | depth_m    |
+---------------+------------+
| 5.0           | 4.959269   |
| 500.0         | 495.333835 |
+---------------+------------+
```

#### `map_units(unit, target_unit, value)`

Converts a numeric `value` from `unit` to `target_unit`. Each unit is a SeaDataNet P06 identifier.

| Argument | Type | Description |
| -------- | ---- | ----------- |
| `unit` | `VARCHAR` | Source unit identifier |
| `target_unit` | `VARCHAR` | Target unit identifier |
| `value` | `DOUBLE` | Value to convert |

Returns `DOUBLE`. The function knows the dissolved-oxygen units only. It converts in each direction
between these three units:

| Identifier | Unit |
| --- | --- |
| `SDN:P06::KGUM` | Micromoles per kilogram |
| `SDN:P06::UPOX` | Micromoles per litre |
| `SDN:P06::UMLL` | Millilitres per litre |

Each other pair of units gives `NULL`, also two equal units.

```sql
SELECT
    map_units('SDN:P06::UMLL', 'SDN:P06::UPOX', 6.0) AS oxygen_umol_per_l,
    map_units('SDN:P06::UPAA', 'SDN:P06::UPOX', 6.0) AS no_pair
```

```text
+-------------------+---------+
| oxygen_umol_per_l | no_pair |
+-------------------+---------+
| 267.9648          | NULL    |
+-------------------+---------+
```

### Cross-vocabulary mapping

The functions find a result in one of three ways:

- **Lookup.** The function finds the input in a table. An unknown input gives `NULL`. Most
  functions work this way.
- **Code in parentheses.** The function takes the code in the first `(...)` of the text and adds
  the prefix of the vocabulary, for example `CTD (130)` gives `SDN:L05::130`. It does no lookup.
  The EDMO functions take the last `(...)`.
- **Fixed value.** The Argo instrument and platform functions return one value for each input.

Some functions take a bare code, for example `'64PE'`. Others take the full URN, for example
`'SDN:C17::64PE'`. The examples show the form that each function takes. BeaconDB 2.1.0-rc.4 gave
each result.

#### Common

<FnTable>

<FnRow name="map_c17(c17)" args="`c17` VARCHAR, a bare C17 code" returns="`VARCHAR`" desc="Check a C17 platform code. Returns its URN, or `NULL` for an unknown code">

```sql
SELECT map_c17('64PE') AS result
```

```text
+---------------+
| result        |
+---------------+
| SDN:C17::64PE |
+---------------+
```

</FnRow>

<FnRow name="map_c17_l06(c17)" args="`c17` VARCHAR, a C17 URN" returns="`VARCHAR`" desc="C17 platform → L06 platform type">

```sql
SELECT map_c17_l06('SDN:C17::64PE') AS result
```

```text
+-------------+
| result      |
+-------------+
| SDN:L06::31 |
+-------------+
```

</FnRow>

<FnRow name="map_call_sign_c17(call_sign, time)" args="`call_sign` VARCHAR, `time` TIMESTAMP" returns="`VARCHAR`" desc="Vessel call sign at `time` → C17 platform. `NULL` outside the service period of the vessel">

```sql
SELECT map_call_sign_c17('PGRQ', TIMESTAMP '2020-01-01 00:00:00') AS result
```

```text
+---------------+
| result        |
+---------------+
| SDN:C17::64PE |
+---------------+
```

</FnRow>

<FnRow name="map_l22_l05(l22)" args="`l22` VARCHAR, an L22 URN" returns="`VARCHAR`" desc="L22 instrument → L05 instrument category">

```sql
SELECT map_l22_l05('SDN:L22::TOOL0058') AS result
```

```text
+--------------+
| result       |
+--------------+
| SDN:L05::130 |
+--------------+
```

</FnRow>

<FnRow name="map_measuring_area_type_feature_type(type)" args="`type` VARCHAR" returns="`VARCHAR`" desc="Measuring area type → CDI feature type. Text that contains `curve` gives `trajectory`, text that contains `point` gives `profile`. The match is case-sensitive">

```sql
SELECT map_measuring_area_type_feature_type('curve') AS result
```

```text
+------------+
| result     |
+------------+
| trajectory |
+------------+
```

</FnRow>

<FnRow name="map_wmo_instrument_type_l05(wmo)" args="`wmo` VARCHAR" returns="`VARCHAR`" desc="WMO instrument code → L05">

```sql
SELECT map_wmo_instrument_type_l05('834') AS result
```

```text
+--------------+
| result       |
+--------------+
| SDN:L05::130 |
+--------------+
```

</FnRow>

<FnRow name="map_wmo_instrument_type_l22(wmo)" args="`wmo` VARCHAR" returns="`VARCHAR`" desc="WMO instrument code → L22">

```sql
SELECT map_wmo_instrument_type_l22('830') AS result
```

```text
+-------------------+
| result            |
+-------------------+
| SDN:L22::TOOL0001 |
+-------------------+
```

</FnRow>

</FnTable>

#### CMEMS

<FnTable>

<FnRow name="map_cmems_bigram_l05(bigram)" args="`bigram` VARCHAR" returns="`VARCHAR`" desc="CMEMS platform bigram → L05">

```sql
SELECT map_cmems_bigram_l05('CT') AS result
```

```text
+--------------+
| result       |
+--------------+
| SDN:L05::130 |
+--------------+
```

</FnRow>

<FnRow name="map_cmems_bigram_l06(bigram, wmo_instrument_type)" args="`bigram` VARCHAR, `wmo_instrument_type` VARCHAR" returns="`VARCHAR`" desc="CMEMS platform bigram and WMO instrument type → L06">

```sql
SELECT map_cmems_bigram_l06('CT', '995') AS result
```

```text
+-------------+
| result      |
+-------------+
| SDN:L06::70 |
+-------------+
```

</FnRow>

</FnTable>

#### CORA

<FnTable>

<FnRow name="map_cora_instrument_l05(instrument)" args="`instrument` VARCHAR" returns="`VARCHAR`" desc="CORA instrument type → L05. The table holds `810` and `820`">

```sql
SELECT map_cora_instrument_l05('810') AS result
```

```text
+-------------+
| result      |
+-------------+
| SDN:L05::30 |
+-------------+
```

</FnRow>

<FnRow name="map_cora_instrument_l22(instrument)" args="`instrument` VARCHAR" returns="`VARCHAR`" desc="CORA instrument type → L22">

```sql
SELECT map_cora_instrument_l22('830') AS result
```

```text
+-------------------+
| result            |
+-------------------+
| SDN:L22::TOOL0001 |
+-------------------+
```

</FnRow>

<FnRow name="map_cora_platform_l06(bigram, wmo_instrument_type)" args="`bigram` VARCHAR, `wmo_instrument_type` VARCHAR" returns="`VARCHAR`" desc="CORA platform bigram → L06">

```sql
SELECT map_cora_platform_l06('PF', '831') AS result
```

```text
+-------------+
| result      |
+-------------+
| SDN:L06::46 |
+-------------+
```

</FnRow>

</FnTable>

#### EMODnet Chemistry

<FnTable>

<FnRow name="map_emodnet_chemistry_instrument_l05(instrument)" args="`instrument` VARCHAR" returns="`VARCHAR`" desc="Code in parentheses → L05">

```sql
SELECT map_emodnet_chemistry_instrument_l05('CTD (130)') AS result
```

```text
+--------------+
| result       |
+--------------+
| SDN:L05::130 |
+--------------+
```

</FnRow>

<FnRow name="map_emodnet_chemistry_instrument_l05_multi(instrument)" args="`instrument` VARCHAR" returns="`VARCHAR`" desc="Each code in parentheses → L05, joined with ` | `. Text with no code gives an empty string">

```sql
SELECT map_emodnet_chemistry_instrument_l05_multi('CTD (130) and XBT (132)') AS result
```

```text
+-----------------------------+
| result                      |
+-----------------------------+
| SDN:L05::130 | SDN:L05::132 |
+-----------------------------+
```

</FnRow>

<FnRow name="map_emodnet_chemistry_instrument_info_l22(line, p01)" args="`line` VARCHAR, entries `P01 L22` separated by `|`, `p01` VARCHAR, a P01 URN" returns="`VARCHAR`" desc="The L22 of `p01` in `line`">

```sql
SELECT map_emodnet_chemistry_instrument_info_l22('SDN:P01::TEMPPR01 SDN:L22::TOOL0058 | SDN:P01::PSLTZZ01 SDN:L22::TOOL0058', 'SDN:P01::TEMPPR01') AS result
```

```text
+-------------------+
| result            |
+-------------------+
| SDN:L22::TOOL0058 |
+-------------------+
```

</FnRow>

<FnRow name="map_emodnet_chemistry_originator_edmo(originator)" args="`originator` VARCHAR" returns="`VARCHAR`" desc="Code in the last parentheses → EDMO code">

```sql
SELECT map_emodnet_chemistry_originator_edmo('NIOZ (630)') AS result
```

```text
+--------+
| result |
+--------+
| 630    |
+--------+
```

</FnRow>

<FnRow name="map_emodnet_chemistry_p35_contributor_codes_p01(contributor_codes, p35)" args="`contributor_codes` VARCHAR, entries `P35 = [ P01 … ]` separated by `,`, `p35` VARCHAR, a P35 URN" returns="`VARCHAR`" desc="The first P01 of `p35` in `contributor_codes`">

```sql
SELECT map_emodnet_chemistry_p35_contributor_codes_p01('SDN:P35::WATERTEMP = [ SDN:P01::TEMPPR01 SDN:P06::UPAA ]', 'SDN:P35::WATERTEMP') AS result
```

```text
+-------------------+
| result            |
+-------------------+
| SDN:P01::TEMPPR01 |
+-------------------+
```

</FnRow>

<FnRow name="map_emodnet_chemistry_platform_l06(platform)" args="`platform` VARCHAR" returns="`VARCHAR`" desc="Code in parentheses → L06">

```sql
SELECT map_emodnet_chemistry_platform_l06('research vessel (31)') AS result
```

```text
+-------------+
| result      |
+-------------+
| SDN:L06::31 |
+-------------+
```

</FnRow>

</FnTable>

#### SeaDataNet

<FnTable>

<FnRow name="map_seadatanet_instrument_l05(instrument)" args="`instrument` VARCHAR" returns="`VARCHAR`" desc="Code in parentheses → L05">

```sql
SELECT map_seadatanet_instrument_l05('CTD (130)') AS result
```

```text
+--------------+
| result       |
+--------------+
| SDN:L05::130 |
+--------------+
```

</FnRow>

<FnRow name="map_seadatanet_platform_l06(platform)" args="`platform` VARCHAR" returns="`VARCHAR`" desc="Code in parentheses → L06">

```sql
SELECT map_seadatanet_platform_l06('research vessel (31)') AS result
```

```text
+-------------+
| result      |
+-------------+
| SDN:L06::31 |
+-------------+
```

</FnRow>

<FnRow name="map_platform_c17_l06(c17)" args="`c17` VARCHAR, a C17 URN" returns="`VARCHAR`" desc="C17 platform → L06 platform type">

```sql
SELECT map_platform_c17_l06('SDN:C17::64PE') AS result
```

```text
+-------------+
| result      |
+-------------+
| SDN:L06::31 |
+-------------+
```

</FnRow>

<FnRow name="map_seadatanet_instrument_l05_salinity(instrument)" args="`instrument` VARCHAR, a list of codes in parentheses" returns="`VARCHAR`" desc="The first code that is a salinity sensor → L05. With no such code, the first code">

```sql
SELECT map_seadatanet_instrument_l05_salinity('water temperature sensor (134), CTD (130)') AS result
```

```text
+--------------+
| result       |
+--------------+
| SDN:L05::130 |
+--------------+
```

</FnRow>

<FnRow name="map_seadatanet_instrument_l05_temperature(instrument)" args="`instrument` VARCHAR, a list of codes in parentheses" returns="`VARCHAR`" desc="The first code that is a temperature sensor → L05. With no such code, the first code">

```sql
SELECT map_seadatanet_instrument_l05_temperature('water temperature sensor (134), CTD (130)') AS result
```

```text
+--------------+
| result       |
+--------------+
| SDN:L05::134 |
+--------------+
```

</FnRow>

<FnRow name="map_originator_edmo(originator)" args="`originator` VARCHAR" returns="`VARCHAR`" desc="Code in the last parentheses → EDMO code">

```sql
SELECT map_originator_edmo('NIOZ (630)') AS result
```

```text
+--------+
| result |
+--------+
| 630    |
+--------+
```

</FnRow>

</FnTable>

#### Argo

<FnTable>

<FnRow name="map_argo_instrument_l05(sensor_model)" args="`sensor_model` BIGINT" returns="`VARCHAR`" desc="Always `SDN:L05::130`, also for `NULL`">

```sql
SELECT map_argo_instrument_l05(6901001) AS result
```

```text
+--------------+
| result       |
+--------------+
| SDN:L05::130 |
+--------------+
```

</FnRow>

<FnRow name="map_argo_platform_l06(platform_type)" args="`platform_type` BIGINT" returns="`VARCHAR`" desc="Always `SDN:L06::46`, also for `NULL`">

```sql
SELECT map_argo_platform_l06(6901001) AS result
```

```text
+-------------+
| result      |
+-------------+
| SDN:L06::46 |
+-------------+
```

</FnRow>

<FnRow name="map_argo_platform_edmo(platform_number)" args="`platform_number` VARCHAR" returns="`VARCHAR`" desc="Argo platform number → EDMO code of the institute">

```sql
SELECT map_argo_platform_edmo('6901001') AS result
```

```text
+--------+
| result |
+--------+
| 1054   |
+--------+
```

</FnRow>

</FnTable>

#### World Ocean Database (WOD)

<FnTable>

<FnRow name="map_wod_instrument_l05(instrument)" args="`instrument` VARCHAR, the full WOD label" returns="`VARCHAR`" desc="WOD instrument → L05">

```sql
SELECT map_wod_instrument_l05('CTD: SBE 9 (Deep ocean precision CTD, Sea-Bird Electronics, Inc.)') AS result
```

```text
+--------------+
| result       |
+--------------+
| SDN:L05::130 |
+--------------+
```

</FnRow>

<FnRow name="map_wod_instrument_l22(instrument)" args="`instrument` VARCHAR, the full WOD label" returns="`VARCHAR`" desc="WOD instrument → L22">

```sql
SELECT map_wod_instrument_l22('CTD: SBE 911plus (Sea-Bird Electronics, Inc.)') AS result
```

```text
+-------------------+
| result            |
+-------------------+
| SDN:L22::TOOL0058 |
+-------------------+
```

</FnRow>

<FnRow name="map_wod_instrument_l33(instrument)" args="`instrument` VARCHAR, the full WOD label" returns="`VARCHAR`" desc="WOD XBT or XCTD instrument → L33">

```sql
SELECT map_wod_instrument_l33('XBT: DEEP BLUE (TSK - TSURUMI SEIKI Co.)') AS result
```

```text
+--------------+
| result       |
+--------------+
| SDN:L33::251 |
+--------------+
```

</FnRow>

<FnRow name="map_wod_platform_c17(platform)" args="`platform` VARCHAR, the full WOD label" returns="`VARCHAR`" desc="WOD platform → C17">

```sql
SELECT map_wod_platform_c17('METEOR (R/V; call sign DBBH; built 1986; IMO8411279)') AS result
```

```text
+---------------+
| result        |
+---------------+
| SDN:C17::06M3 |
+---------------+
```

</FnRow>

<FnRow name="map_wod_quality_flag(flag)" args="`flag` BIGINT" returns="`VARCHAR`" desc="WOD quality flag → SeaDataNet L20 flag: 0 gives `1`, 1 to 5 give `3`, 6 to 9 give `4`. Other values give `NULL`">

```sql
SELECT map_wod_quality_flag(0) AS result
```

```text
+--------+
| result |
+--------+
| 1      |
+--------+
```

</FnRow>

<FnRow name="map_wod_edmo(institute)" args="`institute` VARCHAR, the full EDMO name, case insensitive" returns="`BIGINT`" desc="Institute name → EDMO code">

```sql
SELECT map_wod_edmo('Royal Netherlands Institute for Sea Research') AS result
```

```text
+--------+
| result |
+--------+
| 630    |
+--------+
```

</FnRow>

<FnRow name="map_wod_edmo_approx(institute)" args="`institute` VARCHAR, the WOD institute name, case insensitive" returns="`BIGINT`" desc="WOD institute name → EDMO code. An unknown name or `NULL` gives `1051` (unknown)">

```sql
SELECT map_wod_edmo_approx('SCIENTIFIC INFORMATION SYSTEMS FOR THE SEA (SISMER)') AS result
```

```text
+--------+
| result |
+--------+
| 486    |
+--------+
```

</FnRow>

</FnTable>

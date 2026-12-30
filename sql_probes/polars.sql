-- What can Polars' SQL say? Format: .github/scripts/sql_probes.py. Findings: SQL_LEARNING.md.
-- Statements are separated by blank lines. Every TRY starts from the SETUP below. `lake` is the
-- OneLake catalog. The $names are query parameters, passed from
-- Python: the docs list no SQL variables.
-- PARAMS {"schema_t": "lake.dev.t", "schema_a": "lake.dev.a", "new_schema": "lake.dev_new", "tbl": "lake.dev.t", "tbl2": "lake.dev.t2", "col": "^id$", "nums": "^(a|b)$", "txt": "INSERT INTO lake.dev.a VALUES (1)"}

-- SETUP
CREATE TABLE lake.dev.t AS SELECT * FROM (VALUES (1, 'a'), (1, 'b'), (2, 'c')) AS v(id, name);

CREATE TABLE lake.prod.t AS SELECT * FROM (VALUES (3, 'p')) AS v(id, name);

CREATE TABLE lake.dev.layout AS SELECT * FROM (VALUES (1, 'id', 'INT'), (2, 'name', 'VARCHAR'), (3, 'score', 'DOUBLE')) AS v(pos, name, typ);

CREATE TABLE lake.dev.raw AS SELECT * FROM (VALUES ('1.5', '2', 'x')) AS v(a, b, c);

CREATE TABLE lake.dev.a (i INT);

CREATE TABLE lake.dev.b (i INT);

CREATE TABLE lake.dev.todo AS SELECT * FROM (VALUES ('lake.dev.a'), ('lake.dev.b')) AS v(tbl);

-- PROBE 1a Read from a schema named by a variable
-- TRY native: a parameter as the table name
-- EXPECT [[3]]
SELECT COUNT(*) AS n FROM $schema_t;

-- TRY native: query_table()
-- EXPECT [[3]]
SELECT COUNT(*) AS n FROM query_table($schema_t);

-- TRY native: IDENTIFIER()
-- EXPECT [[3]]
SELECT COUNT(*) AS n FROM IDENTIFIER($schema_t);

-- PROBE 1b Write to a schema named by a variable
-- TRY native: a parameter as the table name
-- EXPECT [[1]]
INSERT INTO $schema_a VALUES (1);

SELECT COUNT(*) AS n FROM lake.dev.a;

-- TRY native: IDENTIFIER()
-- EXPECT [[1]]
INSERT INTO IDENTIFIER($schema_a) VALUES (1);

SELECT COUNT(*) AS n FROM lake.dev.a;

-- TRY workaround: USE the schema, then write unqualified
-- EXPECT [[1]]
USE lake.dev;

INSERT INTO a VALUES (1);

SELECT COUNT(*) AS n FROM lake.dev.a;

-- PROBE 1c Create a schema named by a variable
-- TRY native: a parameter as the name
-- EXPECT [[1]]
CREATE SCHEMA $new_schema;

CREATE TABLE lake.dev_new.x AS SELECT * FROM (VALUES (1)) AS v(i);

SELECT COUNT(*) AS n FROM lake.dev_new.x;

-- TRY native: IDENTIFIER()
-- EXPECT [[1]]
CREATE SCHEMA IDENTIFIER($new_schema);

CREATE TABLE lake.dev_new.x AS SELECT * FROM (VALUES (1)) AS v(i);

SELECT COUNT(*) AS n FROM lake.dev_new.x;

-- PROBE 2a SELECT from a table named by a variable
-- TRY native: a parameter as the table name
-- EXPECT [[3]]
SELECT COUNT(*) AS n FROM $tbl;

-- TRY native: query_table()
-- EXPECT [[3]]
SELECT COUNT(*) AS n FROM query_table($tbl);

-- TRY native: IDENTIFIER()
-- EXPECT [[3]]
SELECT COUNT(*) AS n FROM IDENTIFIER($tbl);

-- PROBE 2b INSERT into a table named by a variable
-- TRY native: a parameter as the table name
-- EXPECT [[4]]
INSERT INTO $tbl VALUES (9, 'z');

SELECT COUNT(*) AS n FROM lake.dev.t;

-- TRY native: IDENTIFIER()
-- EXPECT [[4]]
INSERT INTO IDENTIFIER($tbl) VALUES (9, 'z');

SELECT COUNT(*) AS n FROM lake.dev.t;

-- PROBE 2c MERGE into a table named by a variable
-- TRY native: a parameter as the table name
-- EXPECT [["new"]]
MERGE INTO $tbl AS t USING (SELECT * FROM (VALUES (2, 'new')) AS v(id, name)) AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET name = s.name;

SELECT name FROM lake.dev.t WHERE id = 2;

-- TRY native: IDENTIFIER()
-- EXPECT [["new"]]
MERGE INTO IDENTIFIER($tbl) AS t USING (SELECT * FROM (VALUES (2, 'new')) AS v(id, name)) AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET name = s.name;

SELECT name FROM lake.dev.t WHERE id = 2;

-- PROBE 2d CREATE and DROP a table named by a variable
-- TRY native: a parameter as the table name
-- EXPECT [[1, 5]]
CREATE TABLE $tbl2 AS SELECT * FROM (VALUES (1)) AS v(x);

DROP TABLE $tbl;

CREATE TABLE lake.dev.t AS SELECT * FROM (VALUES (5)) AS v(x);

SELECT (SELECT x FROM lake.dev.t2) AS a, (SELECT x FROM lake.dev.t) AS b;

-- TRY native: IDENTIFIER()
-- EXPECT [[1, 5]]
CREATE TABLE IDENTIFIER($tbl2) AS SELECT * FROM (VALUES (1)) AS v(x);

DROP TABLE IDENTIFIER($tbl);

CREATE TABLE lake.dev.t AS SELECT * FROM (VALUES (5)) AS v(x);

SELECT (SELECT x FROM lake.dev.t2) AS a, (SELECT x FROM lake.dev.t) AS b;

-- PROBE 3 Select a column named by a variable
-- TRY workaround: COLUMNS() with a query parameter, the name passed from Python
-- EXPECT [[1], [1], [2]]
SELECT COLUMNS($col) FROM lake.dev.t;

-- PROBE 4 Run any statement built as text
-- TRY native: EXECUTE IMMEDIATE
-- EXPECT [[1]]
EXECUTE IMMEDIATE $txt;

SELECT COUNT(*) AS n FROM lake.dev.a;

-- TRY native: query()
-- EXPECT [[1]]
SELECT * FROM query($txt);

SELECT COUNT(*) AS n FROM lake.dev.a;

-- PROBE 5 Write a function that takes a table and returns a table
-- TRY native: a table macro, the parameter in FROM
-- EXPECT [[2]]
CREATE MACRO first_rows(tbl) AS TABLE SELECT * FROM tbl LIMIT 2;

SELECT COUNT(*) AS n FROM first_rows(lake.dev.t);

-- TRY native: the same, the name passed as text
-- EXPECT [[2]]
CREATE MACRO first_rows(tbl) AS TABLE SELECT * FROM tbl LIMIT 2;

SELECT COUNT(*) AS n FROM first_rows('lake.dev.t');

-- TRY native: a table macro over query_table()
-- EXPECT [[2]]
CREATE MACRO first_rows(tbl) AS TABLE SELECT * FROM query_table(tbl) LIMIT 2;

SELECT COUNT(*) AS n FROM first_rows('lake.dev.t');

-- TRY workaround: the macro reads a fixed temp table, replaced before each call
-- EXPECT [[2]]
CREATE OR REPLACE TEMP TABLE input AS SELECT * FROM lake.dev.t;

CREATE MACRO first_rows() AS TABLE SELECT * FROM input LIMIT 2;

SELECT COUNT(*) AS n FROM first_rows();

-- PROBE 6 Write a generic dedup(table, key)
-- TRY native: a table macro with both as parameters
-- EXPECT [[1], [2]]
CREATE MACRO dedup(tbl, key) AS TABLE SELECT * FROM tbl QUALIFY ROW_NUMBER() OVER (PARTITION BY key ORDER BY key) = 1;

SELECT id FROM dedup(lake.dev.t, id);

-- TRY workaround: the table through a fixed temp table, the key as a pattern for COLUMNS()
-- EXPECT [[1], [2]]
CREATE OR REPLACE TEMP TABLE input AS SELECT * FROM lake.dev.t;

CREATE MACRO dedup(key) AS TABLE WITH keyed AS (SELECT *, COLUMNS(key) AS dedup_key FROM input) SELECT * FROM keyed QUALIFY ROW_NUMBER() OVER (PARTITION BY dedup_key ORDER BY dedup_key) = 1;

SELECT id FROM dedup('^id$');

-- TRY workaround: both fixed names, renamed into a temp table before each call
-- EXPECT [[1], [2]]
CREATE OR REPLACE TEMP TABLE input AS SELECT *, id AS dedup_key FROM lake.dev.t;

CREATE MACRO dedup() AS TABLE SELECT * FROM input QUALIFY ROW_NUMBER() OVER (PARTITION BY dedup_key ORDER BY dedup_key) = 1;

SELECT id FROM dedup();

-- PROBE 7a Pass a lambda to your own function
-- TRY native: a macro parameter used where a lambda goes
-- EXPECT [[[2, 3]]]
CREATE MACRO apply_all(l, f) AS LIST_TRANSFORM(l, f);

SELECT apply_all([1, 2], lambda x: x + 1) AS r;

-- PROBE 7b Pass a named function as a value
-- TRY native: its name as the argument
-- EXPECT [[[2, 3]]]
CREATE MACRO inc(x) AS x + 1;

SELECT LIST_TRANSFORM([1, 2], inc) AS r;

-- TRY workaround: wrap it in a lambda
-- EXPECT [[[2, 3]]]
CREATE MACRO inc(x) AS x + 1;

SELECT LIST_TRANSFORM([1, 2], lambda x: inc(x)) AS r;

-- PROBE 7c Write a function that returns a function
-- TRY native: a macro whose body is a lambda
-- EXPECT [[[4, 5]]]
CREATE MACRO adder(n) AS lambda x: x + n;

SELECT LIST_TRANSFORM([1, 2], adder(3)) AS r;

-- TRY native: the same in parentheses
-- EXPECT [[[4, 5]]]
CREATE MACRO adder(n) AS (lambda x: x + n);

SELECT LIST_TRANSFORM([1, 2], adder(3)) AS r;

-- PROBE 8a Read a CSV with a column list kept in a table
-- TRY native: a columns argument from a subquery
-- EXPECT [[1, "ann", 1.5], [2, "bob", 2.5]]
SELECT * FROM read_csv('people.csv', has_header => false, columns => (SELECT ARRAY_AGG(name ORDER BY pos) FROM lake.dev.layout));

-- TRY native: a new_columns argument from a subquery
-- EXPECT [[1, "ann", 1.5], [2, "bob", 2.5]]
SELECT * FROM read_csv('people.csv', has_header => false, new_columns => (SELECT ARRAY_AGG(name ORDER BY pos) FROM lake.dev.layout));

-- TRY native: a schema argument from a subquery
-- EXPECT [[1, "ann", 1.5], [2, "bob", 2.5]]
SELECT * FROM read_csv('people.csv', has_header => false, schema => (SELECT ARRAY_AGG(name || ' ' || typ ORDER BY pos) FROM lake.dev.layout));

-- PROBE 8b Cast only the columns a list names
-- TRY native: CAST over COLUMNS() with a pattern
-- EXPECT [[1.5, 2.0, "x"]]
SELECT CAST(COLUMNS($nums) AS DOUBLE), c FROM lake.dev.raw;

-- TRY native: TRY_CAST over COLUMNS(), from a temp table
-- EXPECT [[1.5, 2.0, "x"]]
CREATE TEMP TABLE raw AS SELECT * FROM lake.dev.raw;

SELECT TRY_CAST(COLUMNS($nums) AS DOUBLE), c FROM raw;

-- TRY native: the :: cast on COLUMNS(), from a temp table
-- EXPECT [[1.5, 2.0, "x"]]
CREATE TEMP TABLE raw AS SELECT * FROM lake.dev.raw;

SELECT COLUMNS($nums)::DOUBLE, c FROM raw;

-- PROBE 9 MERGE without naming the columns
-- TRY native: UPDATE SET * and INSERT *
-- EXPECT [[1, "a"], [1, "b"], [2, "new"], [3, "p"]]
MERGE INTO lake.dev.t AS t USING (SELECT * FROM (VALUES (2, 'new'), (3, 'p')) AS v(id, name)) AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;

SELECT * FROM lake.dev.t;

-- TRY workaround: INSERT OVERWRITE the whole table with kept and new rows
-- EXPECT [[1, "a"], [1, "b"], [2, "new"], [3, "p"]]
CREATE TEMP TABLE batch AS SELECT * FROM (VALUES (2, 'new'), (3, 'p')) AS v(id, name);

INSERT OVERWRITE lake.dev.t SELECT t.* FROM lake.dev.t AS t ANTI JOIN batch AS b ON t.id = b.id UNION ALL SELECT * FROM batch;

SELECT * FROM lake.dev.t;

-- PROBE 10a Create a table only IF a check holds
-- TRY native: IF
-- EXPECT [[0]]
IF (SELECT COUNT(*) FROM lake.dev.t) = 3 THEN CREATE TABLE lake.dev.flag (i INT); END IF;

SELECT COUNT(*) AS n FROM lake.dev.flag;

-- PROBE 10b Loop over a list of tables and load each
-- TRY native: FOR in a script
-- EXPECT [[1, 1]]
BEGIN FOR r AS SELECT tbl FROM lake.dev.todo DO INSERT INTO IDENTIFIER(r.tbl) VALUES (1); END FOR; END;

SELECT (SELECT COUNT(*) FROM lake.dev.a) AS a, (SELECT COUNT(*) FROM lake.dev.b) AS b;

-- PROBE 10c Compute in a loop until a condition holds
-- TRY native: WHILE in a script
-- EXPECT [[15]]
BEGIN
  DECLARE i INT DEFAULT 0;
  DECLARE total INT DEFAULT 0;
  WHILE total <= 10 DO
    SET i = i + 1;
    SET total = total + i;
  END WHILE;
  SELECT total;
END;

-- TRY native: a recursive CTE
-- EXPECT [[15]]
WITH RECURSIVE n(i, total) AS (SELECT 1, 1 UNION ALL SELECT i + 1, total + i + 1 FROM n WHERE total <= 10) SELECT max(total) AS total FROM n;

-- PROBE 10d Repeat a write WHILE a check holds
-- TRY native: WHILE in a script
-- EXPECT [[3]]
BEGIN
  WHILE (SELECT count(*) FROM lake.dev.a) < 3 DO
    INSERT INTO lake.dev.a VALUES (1);
  END WHILE;
END;

SELECT COUNT(*) AS n FROM lake.dev.a;

-- PROBE 10e Leave a loop early
-- TRY native: LEAVE in a FOR loop
-- EXPECT [[1, 0]]
BEGIN
  each: FOR r AS SELECT tbl FROM lake.dev.todo ORDER BY tbl DO
    IF (SELECT count(*) FROM lake.dev.a) > 0 THEN LEAVE each; END IF;
    INSERT INTO IDENTIFIER(r.tbl) VALUES (1);
  END FOR each;
END;

SELECT (SELECT count(*) FROM lake.dev.a) AS a, (SELECT count(*) FROM lake.dev.b) AS b;

-- PROBE 10f Catch an error and carry on
-- TRY native: a CONTINUE handler
-- EXPECT [[7]]
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN END;
  INSERT INTO lake.dev.a SELECT CAST('x' AS INT);
  INSERT INTO lake.dev.a VALUES (7);
END;

SELECT i FROM lake.dev.a;

-- TRY workaround: TRY_CAST, for a failing cast only
-- EXPECT [[7]]
INSERT INTO lake.dev.a SELECT COALESCE(TRY_CAST('x' AS INT), 7) AS i;

SELECT i FROM lake.dev.a;

-- PROBE 11 Stop the script when a check fails
-- TRY native: error()
-- EXPECT ERROR bad rows
SELECT CASE WHEN COUNT(*) = 3 THEN 'ok' ELSE error('wrong check') END AS r FROM lake.dev.t;

SELECT CASE WHEN COUNT(*) = 0 THEN 'ok' ELSE error('bad rows') END AS r FROM lake.dev.t;

-- TRY workaround: a CAST that fails, with the message as its value
-- EXPECT ERROR bad rows
SELECT CAST(CASE WHEN COUNT(*) = 3 THEN '1' ELSE 'wrong check' END AS INT) AS r FROM lake.dev.t;

SELECT CAST(CASE WHEN COUNT(*) = 0 THEN '1' ELSE 'bad rows' END AS INT) AS r FROM lake.dev.t;

-- PROBE 12 Infer typed columns from JSON text, including a later key
-- TRY native: decode JSON and expand the struct
-- EXPECT [[1,null],[2,7]]
WITH events AS (SELECT '{"id":1}' AS payload UNION ALL SELECT '{"id":2,"mw":7}' AS payload)
SELECT item.* FROM (SELECT json_decode(payload) AS item FROM events) AS decoded;

-- TRY workaround: extract and type each known field
-- EXPECT [[1,null],[2,7]]
WITH events AS (SELECT '{"id":1}' AS payload UNION ALL SELECT '{"id":2,"mw":7}' AS payload)
SELECT CAST(payload ->> 'id' AS BIGINT) AS id, CAST(payload ->> 'mw' AS BIGINT) AS mw FROM events;

-- PROBE 13 Linearly interpolate NULL readings by time within each unit
-- TRY native: FILL over each unit ordered by minute
-- EXPECT [["A",0,0],["A",5,3],["A",15,9],["B",0,14],["B",10,6],["B",15,2]]
WITH readings AS (SELECT 'A' AS unit, 0 AS m, 0 AS mw UNION ALL SELECT 'A',5,NULL
UNION ALL SELECT 'A',15,9 UNION ALL SELECT 'B',0,14 UNION ALL SELECT 'B',10,NULL UNION ALL SELECT 'B',15,2)
SELECT unit, m, FILL(mw) OVER (PARTITION BY unit ORDER BY m) AS mw FROM readings;

-- TRY workaround: weight adjacent readings by elapsed minutes for isolated NULLs
-- EXPECT [["A",0,0],["A",5,3],["A",15,9],["B",0,14],["B",10,6],["B",15,2]]
WITH readings AS (SELECT 'A' AS unit, 0 AS m, 0 AS mw UNION ALL SELECT 'A',5,NULL
UNION ALL SELECT 'A',15,9 UNION ALL SELECT 'B',0,14 UNION ALL SELECT 'B',10,NULL UNION ALL SELECT 'B',15,2),
neighbors AS (
    SELECT *, LAG(m) OVER w AS t0, LEAD(m) OVER w AS t1,
           LAG(mw) OVER w AS v0, LEAD(mw) OVER w AS v1
    FROM readings WINDOW w AS (PARTITION BY unit ORDER BY m))
SELECT unit, m, COALESCE(mw, v0 + (v1-v0)*(m-t0)/(t1-t0)) AS mw FROM neighbors;

-- What can Spark's SQL say, and LakeSail's? Format: .github/scripts/sql_probes.py. Findings: SQL_LEARNING.md.
-- Statements are separated by blank lines. Every TRY starts from the SETUP below.

-- The :p_ names are query parameters, passed from Python.
-- PARAMS {"p_schema_t": "dev.t", "p_schema_a": "dev.a", "p_tbl": "dev.t", "p_col": "id"}

-- SETUP
-- CREATE then INSERT: OneLake refuses the staged create behind Spark's CREATE TABLE AS.
CREATE TABLE dev.t (id INT, name STRING) USING iceberg;

INSERT INTO dev.t VALUES (1, 'a'), (1, 'b'), (2, 'c');

CREATE TABLE prod.t (id INT, name STRING) USING iceberg;

INSERT INTO prod.t VALUES (3, 'p');

CREATE TABLE dev.layout (pos INT, name STRING, typ STRING) USING iceberg;

INSERT INTO dev.layout VALUES (1, 'id', 'INT'), (2, 'name', 'STRING'), (3, 'score', 'DOUBLE');

CREATE TABLE dev.raw (a STRING, b STRING, c STRING) USING iceberg;

INSERT INTO dev.raw VALUES ('1.5', '2', 'x');

CREATE TABLE dev.a (i INT) USING iceberg;

CREATE TABLE dev.b (i INT) USING iceberg;

CREATE TABLE dev.todo (tbl STRING) USING iceberg;

INSERT INTO dev.todo VALUES ('dev.a'), ('dev.b');

DECLARE VARIABLE env = 'dev';

DECLARE VARIABLE tbl_name = 'dev.t';

DECLARE VARIABLE col_name = 'id';

DECLARE VARIABLE txt STRING;

-- PROBE 1a Read from a schema named by a variable
-- TRY native: IDENTIFIER()
-- EXPECT [[3]]
SELECT count(*) FROM IDENTIFIER(env || '.t');

-- TRY workaround: IDENTIFIER() with a query parameter, the name passed from Python
-- EXPECT [[3]]
SELECT count(*) FROM IDENTIFIER(:p_schema_t);

-- PROBE 1b Write to a schema named by a variable
-- TRY native: IDENTIFIER()
-- EXPECT [[1]]
INSERT INTO IDENTIFIER(env || '.a') VALUES (1);

SELECT count(*) FROM dev.a;

-- TRY workaround: IDENTIFIER() with a query parameter, the name passed from Python
-- EXPECT [[1]]
INSERT INTO IDENTIFIER(:p_schema_a) VALUES (1);

SELECT count(*) FROM dev.a;

-- PROBE 1c Create a schema named by a variable
-- TRY native: IDENTIFIER()
-- EXPECT [["dev_new"]]
CREATE SCHEMA IDENTIFIER(env || '_new');

SHOW SCHEMAS LIKE 'dev_new';

-- TRY native: EXECUTE IMMEDIATE
-- EXPECT [["dev_new"]]
EXECUTE IMMEDIATE 'CREATE SCHEMA ' || env || '_new';

SHOW SCHEMAS LIKE 'dev_new';

-- PROBE 2a SELECT from a table named by a variable
-- TRY native: IDENTIFIER()
-- EXPECT [[3]]
SELECT count(*) FROM IDENTIFIER(tbl_name);

-- TRY workaround: IDENTIFIER() with a query parameter, the name passed from Python
-- EXPECT [[3]]
SELECT count(*) FROM IDENTIFIER(:p_tbl);

-- PROBE 2b INSERT into a table named by a variable
-- TRY native: IDENTIFIER()
-- EXPECT [[4]]
INSERT INTO IDENTIFIER(tbl_name) VALUES (9, 'z');

SELECT count(*) FROM dev.t;

-- TRY workaround: IDENTIFIER() with a query parameter, the name passed from Python
-- EXPECT [[4]]
INSERT INTO IDENTIFIER(:p_tbl) VALUES (9, 'z');

SELECT count(*) FROM dev.t;

-- PROBE 2c MERGE into a table named by a variable
-- TRY native: IDENTIFIER()
-- EXPECT [["new"]]
MERGE INTO IDENTIFIER(tbl_name) t USING (SELECT 2 AS id, 'new' AS name) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *;

SELECT name FROM dev.t WHERE id = 2;

-- TRY native: EXECUTE IMMEDIATE
-- EXPECT [["new"]]
EXECUTE IMMEDIATE 'MERGE INTO ' || tbl_name || ' t USING (SELECT 2 AS id, \'new\' AS name) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *';

SELECT name FROM dev.t WHERE id = 2;

-- PROBE 2d CREATE and DROP a table named by a variable
-- TRY native: IDENTIFIER()
-- EXPECT [[0, 0]]
CREATE TABLE IDENTIFIER(tbl_name || '2') (x INT) USING iceberg;

DROP TABLE IDENTIFIER(tbl_name);

CREATE TABLE dev.t (x INT) USING iceberg;

SELECT (SELECT count(x) FROM dev.t2), (SELECT count(x) FROM dev.t);

-- PROBE 3 Select a column named by a variable
-- TRY native: IDENTIFIER()
-- EXPECT [[1], [1], [2]]
SELECT IDENTIFIER(col_name) FROM dev.t;

-- TRY workaround: IDENTIFIER() with a query parameter, the name passed from Python
-- EXPECT [[1], [1], [2]]
SELECT IDENTIFIER(:p_col) FROM dev.t;

-- PROBE 4 Run any statement built as text
-- TRY native: EXECUTE IMMEDIATE
-- EXPECT [[1]]
EXECUTE IMMEDIATE 'INSERT INTO dev.a VALUES (1)';

SELECT count(*) FROM dev.a;

-- PROBE 5 Write a function that takes a table and returns a table
-- TRY native: a SQL table function over IDENTIFIER(parameter)
-- EXPECT [[2]]
CREATE TEMPORARY FUNCTION first_rows(tbl STRING) RETURNS TABLE (id INT, name STRING) RETURN SELECT * FROM IDENTIFIER(first_rows.tbl) LIMIT 2;

SELECT count(*) FROM first_rows('dev.t');

-- TRY native: a TABLE parameter
-- EXPECT [[2]]
CREATE TEMPORARY FUNCTION first_rows(tbl TABLE) RETURNS TABLE (id INT, name STRING) RETURN SELECT * FROM tbl LIMIT 2;

SELECT count(*) FROM first_rows(TABLE(dev.t));

-- TRY workaround: a query template in a variable, EXECUTE IMMEDIATE binds the name
-- EXPECT [[1, "a"], [1, "b"], [2, "c"]]
DECLARE VARIABLE first_rows = 'SELECT * FROM IDENTIFIER(:tbl) LIMIT 3';

EXECUTE IMMEDIATE first_rows USING 'dev.t' AS tbl;

-- TRY workaround: a function that returns the query as text, EXECUTE IMMEDIATE runs it
-- EXPECT [[1, "a"], [1, "b"], [2, "c"]]
CREATE TEMPORARY FUNCTION first_rows(tbl STRING) RETURNS STRING RETURN 'SELECT * FROM ' || tbl || ' LIMIT 3';

SET VAR txt = first_rows('dev.t');

EXECUTE IMMEDIATE txt;

-- PROBE 6 Write a generic dedup(table, key)
-- TRY native: a SQL table function over IDENTIFIER(parameter)
-- EXPECT [[1], [2]]
CREATE TEMPORARY FUNCTION dedup(tbl STRING, key STRING) RETURNS TABLE (id INT) RETURN SELECT id FROM (SELECT *, row_number() OVER (PARTITION BY IDENTIFIER(dedup.key) ORDER BY 1) AS rn FROM IDENTIFIER(dedup.tbl)) WHERE rn = 1;

SELECT id FROM dedup('dev.t', 'id');

-- TRY workaround: a query template in a variable, EXECUTE IMMEDIATE binds the names
-- EXPECT [[1], [2]]
DECLARE VARIABLE dedup = 'SELECT id FROM (SELECT *, row_number() OVER (PARTITION BY IDENTIFIER(:key) ORDER BY 1) AS rn FROM IDENTIFIER(:tbl)) WHERE rn = 1';

EXECUTE IMMEDIATE dedup USING 'dev.t' AS tbl, 'id' AS key;

-- TRY workaround: a function that returns the query as text, EXECUTE IMMEDIATE runs it
-- EXPECT [[1], [2]]
CREATE TEMPORARY FUNCTION dedup(tbl STRING, key STRING) RETURNS STRING RETURN 'SELECT id FROM (SELECT *, row_number() OVER (PARTITION BY ' || key || ' ORDER BY 1) AS rn FROM ' || tbl || ') WHERE rn = 1';

SET VAR txt = dedup('dev.t', 'id');

EXECUTE IMMEDIATE txt;

-- PROBE 7a Pass a lambda to your own function
-- TRY native: an untyped parameter
-- EXPECT [[[2, 3]]]
CREATE TEMPORARY FUNCTION apply_all(l ARRAY<INT>, f) RETURNS ARRAY<INT> RETURN transform(l, f);

SELECT apply_all(array(1, 2), x -> x + 1);

-- TRY native: a FUNCTION parameter
-- EXPECT [[[2, 3]]]
CREATE TEMPORARY FUNCTION apply_all(l ARRAY<INT>, f FUNCTION) RETURNS ARRAY<INT> RETURN transform(l, f);

SELECT apply_all(array(1, 2), x -> x + 1);

-- TRY workaround: the lambda as text, EXECUTE IMMEDIATE runs it
-- EXPECT [[[2, 3]]]
DECLARE VARIABLE f = 'x -> x + 1';

EXECUTE IMMEDIATE 'SELECT transform(array(1, 2), ' || f || ')';

-- PROBE 7b Pass a named function as a value
-- TRY native: its name as the argument
-- EXPECT [[[2, 3]]]
CREATE TEMPORARY FUNCTION inc(x INT) RETURNS INT RETURN x + 1;

SELECT transform(array(1, 2), inc);

-- TRY workaround: wrap it in a lambda
-- EXPECT [[[2, 3]]]
CREATE TEMPORARY FUNCTION inc(x INT) RETURNS INT RETURN x + 1;

SELECT transform(array(1, 2), x -> inc(x));

-- TRY workaround: call it by a name held in a variable
-- EXPECT [[2]]
CREATE TEMPORARY FUNCTION inc(x INT) RETURNS INT RETURN x + 1;

DECLARE VARIABLE f = 'inc';

SELECT IDENTIFIER(f)(1);

-- PROBE 7c Write a function that returns a function
-- TRY native: a function whose body is a lambda
-- EXPECT [[[4, 5]]]
CREATE TEMPORARY FUNCTION adder(n INT) RETURN x -> x + n;

SELECT transform(array(1, 2), adder(3));

-- TRY workaround: return the lambda as text, EXECUTE IMMEDIATE runs it
-- EXPECT [[[4, 5]]]
CREATE TEMPORARY FUNCTION adder(n INT) RETURNS STRING RETURN 'x -> x + ' || n;

SET VAR txt = 'SELECT transform(array(1, 2), ' || adder(3) || ')';

EXECUTE IMMEDIATE txt;

-- PROBE 8a Read a CSV with a column list kept in a table
-- TRY native: from_csv() with the schema in a variable
-- EXPECT [[1, "ann", 1.5], [2, "bob", 2.5]]
CREATE TEMPORARY VIEW lines USING text OPTIONS (path 'people.csv');

SET VAR txt = (SELECT array_join(transform(array_sort(collect_list(struct(pos, name, typ))), c -> c.name || ' ' || c.typ), ', ') FROM dev.layout);

SELECT r.* FROM (SELECT from_csv(value, txt) AS r FROM lines);

-- TRY workaround: build CREATE VIEW as text, EXECUTE IMMEDIATE runs it
-- EXPECT [[1, "ann", 1.5], [2, "bob", 2.5]]
SET VAR txt = (SELECT array_join(transform(array_sort(collect_list(struct(pos, name, typ))), c -> c.name || ' ' || c.typ), ', ') FROM dev.layout);

EXECUTE IMMEDIATE 'CREATE TEMPORARY VIEW people (' || txt || ') USING csv OPTIONS (path \'people.csv\')';

SELECT * FROM people;

-- PROBE 8b Cast only the columns a list names
-- TRY native: COLUMNS() with a lambda
-- EXPECT [[1.5, 2.0, "x"]]
SELECT CAST(COLUMNS(c -> array_contains(array('a', 'b'), c)) AS DOUBLE), * EXCEPT (a, b) FROM dev.raw;

-- TRY workaround: build the select list as text, EXECUTE IMMEDIATE runs it
-- EXPECT [[1.5, 2.0, "x"]]
SET VAR txt = 'SELECT ' || array_join(transform(array('a', 'b'), c -> 'CAST(' || c || ' AS DOUBLE)'), ', ') || ', * EXCEPT (' || array_join(array('a', 'b'), ', ') || ') FROM dev.raw';

EXECUTE IMMEDIATE txt;

-- PROBE 9 MERGE without naming the columns
-- TRY native: UPDATE SET * and INSERT *
-- EXPECT [[1, "a"], [1, "b"], [2, "new"], [3, "p"]]
MERGE INTO dev.t t USING (SELECT * FROM VALUES (2, 'new'), (3, 'p') AS v(id, name)) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;

SELECT * FROM dev.t;

-- PROBE 10a Create a table only IF a check holds
-- TRY native: IF in a script
-- EXPECT [[0]]
BEGIN
  IF (SELECT count(*) FROM dev.t) = 3 THEN
    CREATE TABLE dev.flag (i INT) USING iceberg;
  END IF;
END;

SELECT count(*) FROM dev.flag;

-- PROBE 10b Loop over a list of tables and load each
-- TRY native: FOR with IDENTIFIER() on the loop variable
-- EXPECT [[1, 1]]
BEGIN
  FOR r AS SELECT tbl FROM dev.todo DO
    INSERT INTO IDENTIFIER(r.tbl) VALUES (1);
  END FOR;
END;

SELECT (SELECT count(*) FROM dev.a), (SELECT count(*) FROM dev.b);

-- TRY native: FOR with EXECUTE IMMEDIATE
-- EXPECT [[1, 1]]
BEGIN
  FOR r AS SELECT tbl FROM dev.todo DO
    EXECUTE IMMEDIATE 'INSERT INTO ' || r.tbl || ' VALUES (1)';
  END FOR;
END;

SELECT (SELECT count(*) FROM dev.a), (SELECT count(*) FROM dev.b);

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
  WHILE (SELECT count(*) FROM dev.a) < 3 DO
    INSERT INTO dev.a VALUES (1);
  END WHILE;
END;

SELECT count(*) FROM dev.a;

-- PROBE 10e Leave a loop early
-- TRY native: LEAVE in a FOR loop
-- EXPECT [[1, 0]]
BEGIN
  each: FOR r AS SELECT tbl FROM dev.todo ORDER BY tbl DO
    IF (SELECT count(*) FROM dev.a) > 0 THEN LEAVE each; END IF;
    INSERT INTO IDENTIFIER(r.tbl) VALUES (1);
  END FOR each;
END;

SELECT (SELECT count(*) FROM dev.a) AS a, (SELECT count(*) FROM dev.b) AS b;

-- PROBE 10f Catch an error and carry on
-- TRY native: a CONTINUE handler
-- EXPECT [[7]]
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLEXCEPTION BEGIN END;
  INSERT INTO dev.a SELECT CAST('x' AS INT);
  INSERT INTO dev.a VALUES (7);
END;

SELECT i FROM dev.a;

-- TRY native: an EXIT handler in an inner block
-- EXPECT [[7]]
BEGIN
  BEGIN
    DECLARE EXIT HANDLER FOR SQLEXCEPTION BEGIN END;
    INSERT INTO dev.a SELECT CAST('x' AS INT);
  END;
  INSERT INTO dev.a VALUES (7);
END;

SELECT i FROM dev.a;

-- TRY workaround: TRY_CAST, for a failing cast only
-- EXPECT [[7]]
INSERT INTO dev.a SELECT coalesce(try_cast('x' AS INT), 7);

SELECT i FROM dev.a;

-- PROBE 11 Stop the script when a check fails
-- TRY native: raise_error()
-- EXPECT ERROR bad rows
SELECT CASE WHEN (SELECT count(*) FROM dev.t) = 3 THEN 'ok' ELSE raise_error('wrong check') END;

SELECT CASE WHEN (SELECT count(*) FROM dev.t) = 0 THEN 'ok' ELSE raise_error('bad rows') END;

-- PROBE 12 Infer typed columns from JSON text, including a later key
-- TRY native: infer a struct across all records with schema_of_json
-- EXPECT [[1,null],[2,7]]
CREATE TEMP VIEW events AS SELECT * FROM VALUES ('{"id":1}'), ('{"id":2,"mw":7}') AS t(payload);

DECLARE VARIABLE samples STRING;

SET VAR samples = (SELECT concat('[', concat_ws(',', collect_list(payload)), ']') FROM events);

SELECT item.* FROM (SELECT explode(from_json(samples, schema_of_json(samples))) AS item);

-- TRY workaround: supply the structure explicitly
-- EXPECT [[1,null],[2,7]]
SELECT item.* FROM (SELECT from_json(payload, 'id BIGINT, mw BIGINT') AS item
FROM VALUES ('{"id":1}'), ('{"id":2,"mw":7}') AS t(payload));

-- PROBE 13 Linearly interpolate NULL readings by time within each unit
-- TRY native: FILL over each unit ordered by minute
-- EXPECT [["A",0,0],["A",5,3],["A",15,9],["B",0,14],["B",10,6],["B",15,2]]
WITH readings AS (SELECT * FROM VALUES
    ('A',0,0),('A',5,NULL),('A',15,9),('B',0,14),('B',10,NULL),('B',15,2) AS t(unit,m,mw))
SELECT unit, m, FILL(mw) OVER (PARTITION BY unit ORDER BY m) AS mw FROM readings;

-- TRY workaround: weight adjacent readings by elapsed minutes for isolated NULLs
-- EXPECT [["A",0,0],["A",5,3],["A",15,9],["B",0,14],["B",10,6],["B",15,2]]
WITH readings AS (SELECT * FROM VALUES
    ('A',0,0),('A',5,NULL),('A',15,9),('B',0,14),('B',10,NULL),('B',15,2) AS t(unit,m,mw)),
neighbors AS (
    SELECT *, LAG(m) OVER w AS t0, LEAD(m) OVER w AS t1,
           LAG(mw) OVER w AS v0, LEAD(mw) OVER w AS v1
    FROM readings WINDOW w AS (PARTITION BY unit ORDER BY m))
SELECT unit, m, COALESCE(mw, v0 + (v1-v0)*(m-t0)/(t1-t0)) AS mw FROM neighbors;

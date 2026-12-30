-- What can DuckDB's SQL say, and Iceblood's? Format: .github/scripts/sql_probes.py. Findings: SQL_LEARNING.md.
-- Statements are separated by blank lines. Every TRY starts from the SETUP below.

-- SETUP
create table dev.t as from (values (1, 'a'), (1, 'b'), (2, 'c')) v(id, name);

create table prod.t as from (values (3, 'p')) v(id, name);

create table dev.layout as from (values (1, 'id', 'INT'), (2, 'name', 'VARCHAR'), (3, 'score', 'DOUBLE')) v(pos, name, typ);

create table dev.raw as select '1.5' as a, '2' as b, 'x' as c;

create table dev.a (i int);

create table dev.b (i int);

create table dev.todo as from (values ('dev.a'), ('dev.b')) v(tbl);

set variable env = 'dev';

set variable tbl = 'dev.t';

set variable col = 'id';

-- PROBE 1a Read from a schema named by a variable
-- TRY native: query_table() takes a computed name
-- EXPECT [[3]]
select count(*) from query_table(getvariable('env') || '.t');

-- PROBE 1b Write to a schema named by a variable
-- TRY native: query_table() as the target
-- EXPECT [[1]]
insert into query_table(getvariable('env') || '.a') values (1);

select count(*) from dev.a;

-- TRY native: IDENTIFIER()
-- EXPECT [[1]]
insert into identifier(getvariable('env') || '.a') values (1);

select count(*) from dev.a;

-- TRY workaround: SET schema takes a variable, then write unqualified
-- EXPECT [[1]]
set schema = getvariable('env');

insert into a values (1);

select count(*) from dev.a;

-- PROBE 1c Create a schema named by a variable
-- TRY native: an expression as the name
-- EXPECT [[1]]
create schema getvariable('env') || '_new';

create table dev_new.x as select 1 as i;

select i from dev_new.x;

-- TRY native: IDENTIFIER()
-- EXPECT [[1]]
create schema identifier(getvariable('env') || '_new');

create table dev_new.x as select 1 as i;

select i from dev_new.x;

-- TRY workaround: write the statement to a file, IMPORT DATABASE runs it
-- EXPECT [[1]]
copy (select 'create schema ' || getvariable('env') || '_new;') to 'schema.sql' (format csv, header false, quote '', escape '', delimiter '|');

copy (select '' where false) to 'load.sql' (format csv, header false);

import database '.';

create table dev_new.x as select 1 as i;

select i from dev_new.x;

-- PROBE 2a SELECT from a table named by a variable
-- TRY native: query_table()
-- EXPECT [[3]]
select count(*) from query_table(getvariable('tbl'));

-- PROBE 2b INSERT into a table named by a variable
-- TRY native: query_table() as the target
-- EXPECT [[4]]
insert into query_table(getvariable('tbl')) values (9, 'z');

select count(*) from dev.t;

-- TRY native: IDENTIFIER()
-- EXPECT [[4]]
insert into identifier(getvariable('tbl')) values (9, 'z');

select count(*) from dev.t;

-- TRY workaround: write the statement to a file, IMPORT DATABASE runs it
-- EXPECT [[4]]
copy (select 'insert into ' || getvariable('tbl') || ' values (9, ''z'');') to 'schema.sql' (format csv, header false, quote '', escape '', delimiter '|');

copy (select '' where false) to 'load.sql' (format csv, header false);

import database '.';

select count(*) from dev.t;

-- PROBE 2c MERGE into a table named by a variable
-- TRY native: query_table() as the target
-- EXPECT [["new"]]
merge into query_table(getvariable('tbl')) t using (select 2 as id, 'new' as name) s on t.id = s.id when matched then update;

select name from dev.t where id = 2;

-- TRY native: IDENTIFIER()
-- EXPECT [["new"]]
merge into identifier(getvariable('tbl')) t using (select 2 as id, 'new' as name) s on t.id = s.id when matched then update;

select name from dev.t where id = 2;

-- TRY workaround: write the statement to a file, IMPORT DATABASE runs it
-- EXPECT [["new"]]
copy (select 'merge into ' || getvariable('tbl') || ' t using (select 2 as id, ''new'' as name) s on t.id = s.id when matched then update;') to 'schema.sql' (format csv, header false, quote '', escape '', delimiter '|');

copy (select '' where false) to 'load.sql' (format csv, header false);

import database '.';

select name from dev.t where id = 2;

-- PROBE 2d CREATE and DROP a table named by a variable
-- TRY native: IDENTIFIER()
-- EXPECT [[1, 5]]
create table identifier(getvariable('tbl') || '2') as select 1 as x;

drop table identifier(getvariable('tbl'));

create table dev.t as select 5 as x;

select (select x from dev.t2), (select x from dev.t);

-- TRY workaround: write the statements to a file, IMPORT DATABASE runs them
-- EXPECT [[1, 5]]
copy (select 'create table ' || getvariable('tbl') || '2 as select 1 as x;') to 'schema.sql' (format csv, header false, quote '', escape '', delimiter '|');

copy (select '' where false) to 'load.sql' (format csv, header false);

import database '.';

copy (select 'drop table ' || getvariable('tbl') || ';') to 'schema.sql' (format csv, header false, quote '', escape '', delimiter '|');

copy (select '' where false) to 'load.sql' (format csv, header false);

import database '.';

create table dev.t as select 5 as x;

select (select x from dev.t2), (select x from dev.t);

-- PROBE 3 Select a column named by a variable
-- TRY native: COLUMNS() with a lambda
-- EXPECT [[1], [1], [2]]
select columns(lambda c: c = getvariable('col')) from dev.t;

-- PROBE 4 Run any statement built as text
-- TRY native: EXECUTE IMMEDIATE
-- EXPECT [[1]]
execute immediate 'insert into dev.a values (1)';

select count(*) from dev.a;

-- TRY native: query() with a statement that writes
-- EXPECT [[1]]
from query('insert into dev.a values (1)');

select count(*) from dev.a;

-- TRY workaround: write the statement to a file, IMPORT DATABASE runs it
-- EXPECT [[1]]
copy (select 'insert into dev.a values (1);') to 'schema.sql' (format csv, header false, quote '', escape '', delimiter '|');

copy (select '' where false) to 'load.sql' (format csv, header false);

import database '.';

select count(*) from dev.a;

-- PROBE 5 Write a function that takes a table and returns a table
-- TRY native: a table macro over query_table()
-- EXPECT [[2]]
create temp macro first_rows(tbl, n) as table from query_table(tbl) limit n;

select count(*) from first_rows(getvariable('tbl'), 2);

-- PROBE 6 Write a generic dedup(table, key)
-- TRY native: a table macro, the key read from the row as a struct
-- EXPECT [[1], [2]]
create temp macro dedup(tbl, key) as table from query_table(tbl) r qualify row_number() over (partition by struct_extract(r, key)) = 1;

select id from dedup(getvariable('tbl'), getvariable('col'));

-- PROBE 7a Pass a lambda to your own function
-- TRY native: a macro parameter used where a lambda goes
-- EXPECT [[[2, 3]]]
create temp macro apply_all(l, f) as list_transform(l, f);

select apply_all([1, 2], lambda x: x + 1);

-- PROBE 7b Pass a named function as a value
-- TRY native: its name as the argument
-- EXPECT [[[2, 3]]]
create temp macro inc(x) as x + 1;

select list_transform([1, 2], inc);

-- TRY workaround: wrap it in a lambda
-- EXPECT [[[2, 3]]]
create temp macro inc(x) as x + 1;

select list_transform([1, 2], lambda x: inc(x));

-- PROBE 7c Write a function that returns a function
-- TRY native: a macro whose body is a lambda
-- EXPECT [[[4, 5]]]
create temp macro adder(n) as (lambda x: x + n);

select list_transform([1, 2], adder(3));

-- TRY workaround: keep the lambda in a variable
-- EXPECT [[[4, 5]]]
set variable add3 = (lambda x: x + 3);

select list_transform([1, 2], getvariable('add3'));

-- TRY workaround: return the lambda as text, query() runs it
-- EXPECT [[[4, 5]]]
create temp macro adder(n) as 'lambda x: x + ' || n;

from query('select list_transform([1, 2], ' || adder(3) || ')');

-- PROBE 8a Read a CSV with a column list kept in a table
-- TRY native: build the columns argument from the table
-- EXPECT [[1, "ann", 1.5], [2, "bob", 2.5]]
set variable cols = (select map_from_entries(list((name, typ) order by pos)) from dev.layout);

from read_csv('people.csv', header = false, columns = getvariable('cols'));

-- TRY workaround: build the struct as text, query() turns it into a value
-- EXPECT [[1, "ann", 1.5], [2, "bob", 2.5]]
set variable txt = (select 'select {' || string_agg('''' || name || ''': ''' || typ || '''', ', ' order by pos) || '}' from dev.layout);

set variable cols = (from query(getvariable('txt')));

from read_csv('people.csv', header = false, columns = getvariable('cols'));

-- TRY workaround: write the CREATE TABLE to a file, IMPORT DATABASE runs it
-- EXPECT [[1, "ann", 1.5], [2, "bob", 2.5]]
copy (select 'create table dev.people as from read_csv(''people.csv'', header = false, columns = {' || string_agg('''' || name || ''': ''' || typ || '''', ', ' order by pos) || '});' from dev.layout) to 'schema.sql' (format csv, header false, quote '', escape '', delimiter '|');

copy (select '' where false) to 'load.sql' (format csv, header false);

import database '.';

from dev.people;

-- PROBE 8b Cast only the columns a list names
-- TRY native: CAST over COLUMNS() with a lambda
-- EXPECT [[1.5, 2.0, "x"]]
set variable nums = ['a', 'b'];

select cast(columns(lambda c: list_contains(getvariable('nums'), c)) as double), columns(lambda c: not list_contains(getvariable('nums'), c)) from dev.raw;

-- TRY native: CAST over COLUMNS() with the list
-- EXPECT [[1.5, 2.0, "x"]]
set variable nums = ['a', 'b'];

select cast(columns(getvariable('nums')) as double), c from dev.raw;

-- TRY workaround: build the select as text, query() runs it
-- EXPECT [[1.5, 2.0, "x"]]
set variable nums = ['a', 'b'];

set variable txt = (select 'select ' || string_agg('cast(' || n || ' as double)', ', ') || ', c from dev.raw' from unnest(getvariable('nums')) u(n));

from query(getvariable('txt'));

-- PROBE 9 MERGE without naming the columns
-- TRY native: UPDATE and INSERT with no column list
-- EXPECT [[1, "a"], [1, "b"], [2, "new"], [3, "p"]]
merge into dev.t t using (from (values (2, 'new'), (3, 'p')) v(id, name)) s on t.id = s.id when matched then update when not matched then insert;

from dev.t;

-- PROBE 10a Create a table only IF a check holds
-- TRY native: IF
-- EXPECT [[0]]
if (select count(*) from dev.t) = 3 then create table dev.flag (i int); end if;

select count(*) from dev.flag;

-- TRY native: IF in a DO block
-- EXPECT [[0]]
do $$ begin if (select count(*) from dev.t) = 3 then create table dev.flag (i int); end if; end $$;

select count(*) from dev.flag;

-- TRY workaround: CASE picks the statement, written to a file for IMPORT DATABASE to run
-- EXPECT [[0]]
copy (select case when (select count(*) from dev.t) = 3 then 'create table dev.flag (i int);' else 'select 1;' end) to 'schema.sql' (format csv, header false, quote '', escape '', delimiter '|');

copy (select '' where false) to 'load.sql' (format csv, header false);

import database '.';

select count(*) from dev.flag;

-- PROBE 10b Loop over a list of tables and load each
-- TRY native: FOR
-- EXPECT [[1, 1]]
for r in (from dev.todo) do insert into query_table(r.tbl) values (1); end for;

select (select count(*) from dev.a), (select count(*) from dev.b);

-- TRY native: FOR in a DO block
-- EXPECT [[1, 1]]
do $$ declare name text; begin for name in select tbl from dev.todo loop insert into identifier(name) values (1); end loop; end $$;

select (select count(*) from dev.a), (select count(*) from dev.b);

-- TRY workaround: one statement per row written to a file, IMPORT DATABASE runs them
-- EXPECT [[1, 1]]
copy (select 'insert into ' || tbl || ' values (1);' from dev.todo) to 'schema.sql' (format csv, header false, quote '', escape '', delimiter '|');

copy (select '' where false) to 'load.sql' (format csv, header false);

import database '.';

select (select count(*) from dev.a), (select count(*) from dev.b);

-- PROBE 10c Compute in a loop until a condition holds
-- TRY native: WHILE
-- EXPECT [[15]]
begin
  declare i int default 0;
  declare total int default 0;
  while total <= 10 do
    set i = i + 1;
    set total = total + i;
  end while;
  select total;
end;

-- TRY native: a recursive CTE
-- EXPECT [[15]]
with recursive n(i, total) as (select 1, 1 union all select i + 1, total + i + 1 from n where total <= 10) select max(total) as total from n;

-- PROBE 10d Repeat a write WHILE a check holds
-- TRY native: WHILE
-- EXPECT [[3]]
while (select count(*) from dev.a) < 3 do insert into dev.a values (1); end while;

select count(*) from dev.a;

-- TRY native: WHILE in a DO block
-- EXPECT [[3]]
do $$ begin while (select count(*) from dev.a) < 3 loop insert into dev.a values (1); end loop; end $$;

select count(*) from dev.a;

-- TRY workaround: a capped number of guarded statements written to a file, IMPORT DATABASE runs them
-- EXPECT [[3]]
copy (select 'insert into dev.a select 1 where (select count(*) from dev.a) < 3;' from range(5)) to 'schema.sql' (format csv, header false, quote '', escape '', delimiter '|');

copy (select '' where false) to 'load.sql' (format csv, header false);

import database '.';

select count(*) from dev.a;

-- PROBE 10e Leave a loop early
-- TRY native: LEAVE in a FOR loop
-- EXPECT [[1, 0]]
begin
  each: for r as select tbl from dev.todo order by tbl do
    if (select count(*) from dev.a) > 0 then leave each; end if;
    insert into identifier(r.tbl) values (1);
  end for each;
end;

select (select count(*) from dev.a) as a, (select count(*) from dev.b) as b;

-- TRY native: EXIT in a DO block
-- EXPECT [[1, 0]]
do $$ declare name text; begin for name in select tbl from dev.todo order by tbl loop exit when (select count(*) from dev.a) > 0; insert into identifier(name) values (1); end loop; end $$;

select (select count(*) from dev.a) as a, (select count(*) from dev.b) as b;

-- TRY workaround: guarded statements written to a file, IMPORT DATABASE runs them
-- EXPECT [[1, 0]]
copy (select 'insert into ' || tbl || ' select 1 where (select count(*) from dev.a) = 0;' from dev.todo order by tbl) to 'schema.sql' (format csv, header false, quote '', escape '', delimiter '|');

copy (select '' where false) to 'load.sql' (format csv, header false);

import database '.';

select (select count(*) from dev.a) as a, (select count(*) from dev.b) as b;

-- PROBE 10f Catch an error and carry on
-- TRY native: an EXCEPTION block
-- EXPECT [[7]]
do $$ begin insert into dev.a values ('x'); exception when others then insert into dev.a values (7); end $$;

select i from dev.a;

-- TRY workaround: TRY(), for an expression only
-- EXPECT [[7]]
insert into dev.a select coalesce(try(cast('x' as int)), 7);

select i from dev.a;

-- PROBE 11 Stop the script when a check fails
-- TRY native: error()
-- EXPECT ERROR bad rows
select case when (select count(*) from dev.t) = 3 then 'ok' else error('wrong check') end;

select case when (select count(*) from dev.t) = 0 then 'ok' else error('bad rows') end;

-- PROBE 12 Infer typed columns from JSON text, including a later key
-- TRY native: infer the combined structure, then unpack it
-- EXPECT [[1,null],[2,7]]
create temp view events as select * from (values ('{"id":1}'), ('{"id":2,"mw":7}')) t(payload);

set variable shape = (select json_group_structure(payload::json) from events);

select unnest(from_json(payload, getvariable('shape'))) from events;

-- TRY workaround: supply the structure explicitly
-- EXPECT [[1,null],[2,7]]
select unnest(from_json(payload, '{"id":"BIGINT","mw":"BIGINT"}'))
from (values ('{"id":1}'), ('{"id":2,"mw":7}')) t(payload);

-- PROBE 13 Linearly interpolate NULL readings by time within each unit
-- TRY native: FILL over each unit ordered by minute
-- EXPECT [["A",0,0],["A",5,3],["A",15,9],["B",0,14],["B",10,6],["B",15,2]]
with readings(unit, m, mw) as (values
    ('A',0,0),('A',5,null),('A',15,9),('B',0,14),('B',10,null),('B',15,2))
select unit, m, fill(mw) over (partition by unit order by m) as mw from readings;

-- TRY workaround: weight adjacent readings by elapsed minutes for isolated NULLs
-- EXPECT [["A",0,0],["A",5,3],["A",15,9],["B",0,14],["B",10,6],["B",15,2]]
with readings(unit, m, mw) as (values
    ('A',0,0),('A',5,null),('A',15,9),('B',0,14),('B',10,null),('B',15,2)),
neighbors as (
    select *, lag(m) over w as t0, lead(m) over w as t1,
           lag(mw) over w as v0, lead(mw) over w as v1
    from readings window w as (partition by unit order by m))
select unit, m, coalesce(mw, v0 + (v1-v0)*(m-t0)/(t1-t0)) as mw from neighbors;

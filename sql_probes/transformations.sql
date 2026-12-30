-- Shared across dialects. A static list does not answer a dynamic reshape.
-- PROBE 14 Pivot product categories into columns without listing them
-- TRY native: DuckDB PIVOT discovers the categories
-- EXPECT [["A",5,7],["B",null,4]]
WITH sales AS (SELECT * FROM (VALUES ('A','tea',7),('A','coffee',2),
    ('A','coffee',3),('B','tea',4)) AS t(shop,product,qty))
PIVOT sales ON product USING sum(qty) GROUP BY shop;

-- TRY native: Snowflake PIVOT with ANY
-- EXPECT [["A",5,7],["B",null,4]]
SELECT * FROM (VALUES ('A','tea',7),('A','coffee',2),('A','coffee',3),('B','tea',4))
AS t(shop,product,qty) PIVOT (sum(qty) FOR product IN (ANY ORDER BY product));

-- TRY workaround: build an ordered PIVOT list from the data and run it with EXECUTE IMMEDIATE
-- EXPECT [["A",5,7],["B",null,4]]
CREATE TEMP VIEW sales AS SELECT * FROM (VALUES ('A','tea',7),('A','coffee',2),
    ('A','coffee',3),('B','tea',4)) AS t(shop,product,qty);

DECLARE VARIABLE pivot_sql STRING;

SET VAR pivot_sql = (SELECT concat('SELECT * FROM sales PIVOT (sum(qty) FOR product IN (',
    concat_ws(',', sort_array(collect_set(concat(chr(39), product, chr(39))))), '))') FROM sales);

EXECUTE IMMEDIATE pivot_sql;

-- PROBE 15 Unpivot every month column without listing the months
-- TRY native: UNPIVOT with COLUMNS excluding the key
-- EXPECT [["A","jan",1],["A","feb",2],["B","jan",0],["B","feb",4]]
WITH sales AS (SELECT * FROM (VALUES ('A',1,2),('B',0,4)) AS t(shop,jan,feb))
UNPIVOT sales ON COLUMNS(* EXCLUDE (shop)) INTO NAME mon VALUE qty;

-- TRY native: UNPIVOT with a dynamic column selector in the IN clause
-- EXPECT [["A","jan",1],["A","feb",2],["B","jan",0],["B","feb",4]]
SELECT * FROM (VALUES ('A',1,2),('B',0,4)) AS t(shop,jan,feb)
UNPIVOT (qty FOR mon IN (COLUMNS(* EXCLUDE (shop))));

-- TRY workaround: convert the row to a map, explode it and exclude the key
-- EXPECT [["A","jan",1],["A","feb",2],["B","jan",0],["B","feb",4]]
WITH sales AS (SELECT * FROM (VALUES ('A',1,2),('B',0,4)) AS t(shop,jan,feb)),
expanded AS (SELECT shop, explode(from_json(to_json(struct(*)), 'MAP<STRING,STRING>'))
    AS (mon, amount) FROM sales)
SELECT shop, mon, CAST(amount AS INT) AS qty FROM expanded WHERE mon <> 'shop';

-- PROBE 16 Unpivot quantity and revenue together, keeping each month's pair
-- TRY native: multi-value UNPIVOT
-- EXPECT [["A","jan",2,30],["A","feb",0,0],["B","jan",3,45],["B","feb",1,20]]
SELECT shop, mon, qty, revenue FROM (VALUES ('A',2,30,0,0),('B',3,45,1,20))
AS t(shop,jan_qty,jan_rev,feb_qty,feb_rev)
UNPIVOT ((qty,revenue) FOR mon IN ((jan_qty,jan_rev) AS jan,(feb_qty,feb_rev) AS feb));

-- TRY workaround: UNION ALL one projection per month
-- EXPECT [["A","jan",2,30],["A","feb",0,0],["B","jan",3,45],["B","feb",1,20]]
WITH sales AS (SELECT * FROM (VALUES ('A',2,30,0,0),('B',3,45,1,20))
    AS t(shop,jan_qty,jan_rev,feb_qty,feb_rev))
SELECT shop, 'jan' AS mon, jan_qty AS qty, jan_rev AS revenue FROM sales
UNION ALL SELECT shop, 'feb', feb_qty, feb_rev FROM sales;

-- PROBE 17 Stack extracts by column name when fields move or appear
-- TRY native: UNION ALL BY NAME aligns fields and pads absent ones
-- EXPECT [[1,10,null],[1,10,null],[2,20,3]]
SELECT * FROM (VALUES (1,10),(1,10)) AS t(id,amount)
UNION ALL BY NAME SELECT 20 AS amount, 2 AS id, 3 AS tax;

-- TRY workaround: reorder the second extract and pad the first with NULL
-- EXPECT [[1,10,null],[1,10,null],[2,20,3]]
WITH earlier AS (SELECT * FROM (VALUES (1,10),(1,10)) AS t(id,amount)),
later AS (SELECT 20 AS amount, 2 AS id, 3 AS tax)
SELECT id, amount, CAST(NULL AS INT) AS tax FROM earlier
UNION ALL SELECT id, amount, tax FROM later;

-- PROBE 18 Find the price in effect at each sale, keeping unmatched sales
-- TRY native: ASOF LEFT JOIN on product and time
-- EXPECT [[1,null],[2,10],[3,10],[4,8],[5,30]]
WITH sales AS (SELECT * FROM (VALUES (1,'A',1),(2,'A',2),(3,'A',4),(4,'A',6),(5,'B',4))
    AS t(id,sku,sold)),
prices AS (SELECT * FROM (VALUES ('A',2,10),('A',5,8),('B',3,30)) AS t(sku,since,price))
SELECT s.id, p.price FROM sales s ASOF LEFT JOIN prices p ON s.sku=p.sku AND s.sold>=p.since;

-- TRY native: Snowflake ASOF JOIN with MATCH_CONDITION
-- EXPECT [[1,null],[2,10],[3,10],[4,8],[5,30]]
WITH sales AS (SELECT * FROM (VALUES (1,'A',1),(2,'A',2),(3,'A',4),(4,'A',6),(5,'B',4))
    AS t(id,sku,sold)),
prices AS (SELECT * FROM (VALUES ('A',2,10),('A',5,8),('B',3,30)) AS t(sku,since,price))
SELECT s.id, p.price FROM sales s ASOF JOIN prices p
MATCH_CONDITION (s.sold>=p.since) ON s.sku=p.sku;

-- TRY workaround: rank eligible prices newest first per sale
-- EXPECT [[1,null],[2,10],[3,10],[4,8],[5,30]]
WITH sales AS (SELECT * FROM (VALUES (1,'A',1),(2,'A',2),(3,'A',4),(4,'A',6),(5,'B',4))
    AS t(id,sku,sold)),
prices AS (SELECT * FROM (VALUES ('A',2,10),('A',5,8),('B',3,30)) AS t(sku,since,price)),
ranked AS (SELECT s.id, p.price, row_number() OVER (PARTITION BY s.id ORDER BY p.since DESC) AS rn
    FROM sales s LEFT JOIN prices p ON s.sku=p.sku AND s.sold>=p.since)
SELECT id, price FROM ranked WHERE rn=1;

-- PROBE 19 Group clicks into sessions after 30 minutes of inactivity
-- TRY native: Spark SESSION_WINDOW extends the session after each click
-- EXPECT [["A",0,40,3],["A",80,80,1],["B",5,5,1],["B",45,45,1]]
WITH clicks AS (SELECT * FROM (VALUES ('A',0),('A',40),('A',20),('A',80),('B',5),('B',45))
    AS t(visitor,m))
SELECT visitor, min(m), max(m), count(*) FROM clicks
GROUP BY visitor, session_window(timestamp_seconds(m*60), '30 minutes');

-- TRY native: MATCH_RECOGNIZE groups consecutive clicks less than 30 minutes apart
-- EXPECT [["A",0,40,3],["A",80,80,1],["B",5,5,1],["B",45,45,1]]
WITH clicks AS (SELECT * FROM (VALUES ('A',0),('A',40),('A',20),('A',80),('B',5),('B',45))
    AS t(visitor,m))
SELECT visitor, first_click, last_click, n FROM clicks MATCH_RECOGNIZE (
    PARTITION BY visitor ORDER BY m
    MEASURES min(m) AS first_click, max(m) AS last_click, count(*) AS n
    ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW
    PATTERN (A B*)
    DEFINE B AS B.m - PREV(B.m) < 30
);

-- TRY workaround: mark breaks with LAG and number sessions with a running sum
-- EXPECT [["A",0,40,3],["A",80,80,1],["B",5,5,1],["B",45,45,1]]
WITH clicks AS (SELECT * FROM (VALUES ('A',0),('A',40),('A',20),('A',80),('B',5),('B',45))
    AS t(visitor,m)),
breaks AS (SELECT visitor, m, CASE WHEN m-lag(m) OVER (PARTITION BY visitor ORDER BY m) < 30
    THEN 0 ELSE 1 END AS new_session FROM clicks),
numbered AS (SELECT visitor, m, sum(new_session) OVER (PARTITION BY visitor ORDER BY m
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS session_id FROM breaks)
SELECT visitor, min(m) AS first_click, max(m) AS last_click, count(*) AS clicks
FROM numbered GROUP BY visitor, session_id;

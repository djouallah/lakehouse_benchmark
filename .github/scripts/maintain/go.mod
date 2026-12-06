module github.com/djouallah/lakehouse_benchmark/maintain

go 1.26.3

// The DuckDB leg's maintenance (table_maintenance.yml); the same iceberg-go as the grid's column
// (.github/scripts/capability/iceberg_go/go.mod).
// apache/iceberg-go main 43e3820a05 (2026-12-05; v0.8.0 before): compaction keeps shared position
// deletes (#2681), ADLS storage domain (#2814), empty blob dirs (#2812). v0.8.0 was the first release with the Azure blob listing the orphan
// pass needs (#2187, #2218).
require github.com/apache/iceberg-go v0.8.1-0.20261205003523-43e3820a05ef

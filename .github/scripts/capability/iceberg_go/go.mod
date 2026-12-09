module github.com/djouallah/lakehouse_benchmark/capability_iceberg_go

go 1.26.3

// apache/iceberg-go, pinned, the same as the DuckDB leg's maintenance (.github/scripts/maintain): the
// column shows what the library can do. capability.yml runs
// `go mod tidy`.
require (
	github.com/apache/arrow-go/v18 v18.9.0
	github.com/apache/iceberg-go v0.8.1-0.20261208182221-e544dba07f48
)

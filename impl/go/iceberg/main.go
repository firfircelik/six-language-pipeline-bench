// Gold pr_features -> Apache Iceberg table via iceberg-go, local SQLite catalog (pure-Go modernc driver), local filesystem warehouse.
// Demonstrates: create table, append snapshot 1, schema evolution (add column), append snapshot 2, time travel scan.
package main

import (
	"context"
	dbsql "database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	sqlcat "github.com/apache/iceberg-go/catalog/sql"
	"github.com/apache/iceberg-go/table"
	_ "modernc.org/sqlite"
)

func must(err error, what string) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "FAILED at %s: %v\n", what, err)
		os.Exit(1)
	}
}

func main() {
	ctx := context.Background()
	lakeF := flag.String("lake", "", "lake dir (reads gold/pr_features.parquet)")
	outF := flag.String("out", "", "output dir for the Iceberg warehouse")
	_ = flag.Int("workers", 1, "accepted for contract compatibility")
	flag.Parse()
	src, out := filepath.Join(*lakeF, "gold/pr_features.parquet"), *outF
	out, _ = filepath.Abs(out)
	os.RemoveAll(out)
	os.MkdirAll(filepath.Join(out, "warehouse"), 0o755)
	t0 := time.Now()
	rdr, err := file.OpenParquetFile(src, false)
	must(err, "open parquet")
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{BatchSize: 65536}, memory.DefaultAllocator)
	must(err, "reader")
	full, err := fr.ReadTable(ctx)
	must(err, "read")
	n := full.NumRows()
	half := n / 2
	// snapshot 1: first half without the "draft" column (simulates the older schema)
	sc := full.Schema()
	var keep []int
	for i, f := range sc.Fields() {
		if f.Name != "draft" {
			keep = append(keep, i)
		}
	}
	slice := func(t arrow.Table, lo, hi int64, cols []int) arrow.Table {
		var fs []arrow.Field
		var cs []arrow.Column
		for _, c := range cols {
			fs = append(fs, t.Schema().Field(c))
			cs = append(cs, *array.NewColumnSlice(t.Column(c), lo, hi))
		}
		return array.NewTable(arrow.NewSchema(fs, nil), cs, hi-lo)
	}
	all := make([]int, len(sc.Fields()))
	for i := range all {
		all[i] = i
	}
	part1 := slice(full, 0, half, keep)
	part2 := slice(full, half, n, all)

	db, err := dbsql.Open("sqlite", "file:"+filepath.Join(out, "catalog.db")+"?_pragma=busy_timeout(5000)")
	must(err, "open sqlite")
	cat, err := sqlcat.NewCatalog(ctx, "local", db, sqlcat.SQLite, iceberg.Properties{
		"init_catalog_tables": "true", "warehouse": "file://" + filepath.Join(out, "warehouse")})
	must(err, "new sql catalog")
	must(cat.CreateNamespace(ctx, table.Identifier{"gold"}, nil), "create namespace")
	isc, err := table.ArrowSchemaToIcebergWithFreshIDs(part1.Schema(), false)
	must(err, "arrow->iceberg schema")
	tbl, err := cat.CreateTable(ctx, table.Identifier{"gold", "pr_features"}, isc)
	must(err, "create table")
	tbl, err = tbl.AppendTable(ctx, part1, 65536, nil)
	must(err, "append snapshot 1")
	snap1 := tbl.CurrentSnapshot().SnapshotID

	tx := tbl.NewTransaction()
	must(tx.UpdateSchema(true, false).AddColumn([]string{"draft"}, iceberg.PrimitiveTypes.Bool, "added later: schema evolution", false, nil).Commit(), "add column")
	tbl, err = tx.Commit(ctx)
	must(err, "commit schema change")
	tbl, err = tbl.AppendTable(ctx, part2, 65536, nil)
	must(err, "append snapshot 2")

	cur, err := tbl.Scan().ToArrowTable(ctx)
	must(err, "scan current")
	nulls := 0
	for _, ch := range cur.Column(cur.Schema().FieldIndices("draft")[0]).Data().Chunks() {
		nulls += ch.NullN()
	}
	old, err := tbl.Scan(table.WithSnapshotID(snap1)).ToArrowTable(ctx)
	must(err, "time travel scan")
	res := map[string]any{"iceberg_go": "see go.mod", "rows_source": n, "snapshot1_rows": half, "snapshot2_rows": n - half,
		"scan_current_rows": cur.NumRows(), "scan_current_cols": cur.NumCols(), "draft_nulls_after_evolution": nulls,
		"time_travel_rows": old.NumRows(), "time_travel_cols": old.NumCols(), "snapshots": len(tbl.Metadata().Snapshots()),
		"schema_id": tbl.Schema().ID, "metadata_location": strings.TrimPrefix(tbl.MetadataLocation(), "file://"), "seconds": time.Since(t0).Seconds()}
	res["stage"], res["ok"] = "iceberg", true
	res["rows_current"], res["cols_current"], res["rows_snapshot1"], res["cols_snapshot1"] = cur.NumRows(), cur.NumCols(), old.NumRows(), old.NumCols()
	rb, _ := json.MarshalIndent(res, "", " ")
	os.WriteFile(filepath.Join(out, "_result.json"), rb, 0o644)
	json.NewEncoder(os.Stdout).Encode(map[string]any{"stage": "iceberg", "ok": true, "seconds": res["seconds"]})
}

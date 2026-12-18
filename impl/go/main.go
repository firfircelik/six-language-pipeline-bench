package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"sort"
	"time"
)

func main() {
	initParser()
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: godata etl|ds|version ...")
		os.Exit(2)
	}
	if p := os.Getenv("GODATA_CPUPROFILE"); p != "" { // optional profiling hook
		f, _ := os.Create(p)
		pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}
	switch os.Args[1] {
	case "version":
		bi, _ := debug.ReadBuildInfo()
		deps := map[string]string{}
		for _, d := range bi.Deps {
			deps[d.Path] = d.Version
		}
		json.NewEncoder(os.Stdout).Encode(map[string]any{"go": runtime.Version(), "arrow-go": deps["github.com/apache/arrow-go/v18"], "gonum": deps["gonum.org/v1/gonum"]})
	case "etl":
		fs := flag.NewFlagSet("etl", flag.ExitOnError)
		raw := fs.String("raw", "", "dir with YYYY-MM-DD-H.json.gz files")
		lake := fs.String("lake", "", "lake dir")
		workers := fs.Int("workers", runtime.NumCPU(), "parallel hour files")
		force := fs.Bool("force", false, "reprocess files already in state")
		fs.Parse(os.Args[2:])
		files, _ := filepath.Glob(filepath.Join(*raw, "*.json.gz"))
		sort.Strings(files)
		t0 := time.Now()
		sum, err := runETL(files, *lake, *workers, *force)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		json.NewEncoder(os.Stdout).Encode(map[string]any{"stage": "etl", "ok": true, "lang": "go", "workers": *workers,
			"files_seen": sum.FilesSeen, "files_loaded": sum.FilesLoaded, "files_skipped": sum.FilesSkipped, "rows_ok": sum.RowsOK,
			"quarantined": sum.Quarantined, "dq_failed_hours": sum.DQFailedHours, "summary": sum, "total_s": time.Since(t0).Seconds(),
			"json_parser": jsonParserName, "stage_times": sum.stageTimesJSON()})
	case "ds":
		fs := flag.NewFlagSet("ds", flag.ExitOnError)
		lake := fs.String("lake", "", "lake dir (reads gold/)")
		outDir := fs.String("out", "", "output dir for ds.json and kmeans_labels.csv")
		initF := fs.String("init", "", "frozen k-means initial centers CSV")
		_ = fs.Int("workers", 1, "accepted for contract compatibility; the Go DS stage is single-threaded")
		fs.Parse(os.Args[2:])
		os.MkdirAll(*outDir, 0o755)
		t0 := time.Now()
		out, err := runDS(*lake, *outDir, *initF)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		out["total_s"] = time.Since(t0).Seconds()
		b, _ := json.MarshalIndent(out, "", " ")
		if err := writeFileSync(filepath.Join(*outDir, "ds.json"), b); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		json.NewEncoder(os.Stdout).Encode(map[string]any{"stage": "ds", "ok": true, "total_s": out["total_s"], "stages": out["stages"],
			"stage_times": map[string]any{"ds_s": out["total_s"]}})
	default:
		fmt.Fprintln(os.Stderr, "unknown command")
		os.Exit(2)
	}
}

func writeFileSync(path string, b []byte) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return f.Close()
}

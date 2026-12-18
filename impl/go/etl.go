package main

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
)

var (
	bronzeSchema = arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "type", Type: arrow.BinaryTypes.String},
		{Name: "created_at", Type: tsUTC},
		{Name: "actor_id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "actor_login", Type: arrow.BinaryTypes.String},
		{Name: "repo_id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "repo_name", Type: arrow.BinaryTypes.String},
		{Name: "org_login", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "public", Type: arrow.FixedWidthTypes.Boolean},
		{Name: "payload", Type: arrow.BinaryTypes.String},
	}, nil)
	silverEventsSchema = arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "type", Type: arrow.BinaryTypes.String},
		{Name: "created_at", Type: tsUTC},
		{Name: "actor_login", Type: arrow.BinaryTypes.String},
		{Name: "repo_name", Type: arrow.BinaryTypes.String},
		{Name: "org_login", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "action", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	silverPRSchema = arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "created_at", Type: tsUTC},
		{Name: "repo_name", Type: arrow.BinaryTypes.String},
		{Name: "action", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "number", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "merged", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "additions", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "deletions", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "changed_files", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "commits", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "comments", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "review_comments", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "pr_created_at", Type: tsUTC, Nullable: true},
		{Name: "pr_closed_at", Type: tsUTC, Nullable: true},
		{Name: "draft", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "author_association", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
)

type rawEvent struct {
	ID    string `json:"id"`
	Type  string `json:"type"`
	Actor struct {
		ID    int64  `json:"id"`
		Login string `json:"login"`
	} `json:"actor"`
	Repo struct {
		ID   int64  `json:"id"`
		Name string `json:"name"`
	} `json:"repo"`
	Org *struct {
		Login string `json:"login"`
	} `json:"org"`
	Payload   json.RawMessage `json:"payload"`
	Public    bool            `json:"public"`
	CreatedAt string          `json:"created_at"`
}

type actionOnly struct {
	Action *string `json:"action"`
}

type prPayload struct {
	Action      *string                    `json:"action"`
	Number      *int64                     `json:"number"`
	PullRequest map[string]json.RawMessage `json:"pull_request"`
}

var fileRe = regexp.MustCompile(`(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json\.gz$`)

type hourInfo struct {
	File  string
	Key   string // dt=YYYY-MM-DD/hour=HH
	Start time.Time
}

func parseHour(path string) (hourInfo, error) {
	m := fileRe.FindStringSubmatch(filepath.Base(path))
	if m == nil {
		return hourInfo{}, fmt.Errorf("unexpected file name %s", path)
	}
	h, _ := strconv.Atoi(m[2])
	d, err := time.Parse("2006-01-02", m[1])
	if err != nil {
		return hourInfo{}, err
	}
	st := d.Add(time.Duration(h) * time.Hour)
	return hourInfo{File: path, Key: fmt.Sprintf("dt=%s/hour=%02d", m[1], h), Start: st}, nil
}

// DQ report per hour
type dqReport struct {
	File           string           `json:"file"`
	Key            string           `json:"key"`
	SHA256         string           `json:"sha256"`
	Bytes          int64            `json:"bytes"`
	LinesIn        int64            `json:"lines_in"`
	RowsOK         int64            `json:"rows_ok"`
	DupInFile      int64            `json:"dup_in_file"`
	Quarantined    map[string]int64 `json:"quarantined"`
	EmptyActorRepo int64            `json:"empty_actor_or_repo"`
	OrgNull        int64            `json:"org_null"`
	PREvents       int64            `json:"pr_events"`
	PRClosed       int64            `json:"pr_closed"`
	PRClosedNoFeat int64            `json:"pr_closed_missing_features"`
	TypeCounts     map[string]int64 `json:"type_counts"`
	TopKeys        []string         `json:"top_level_keys_sampled"`
	PRKeys         []string         `json:"pull_request_keys"`
	DriftAdded     []string         `json:"pr_keys_added_vs_baseline"`
	DriftRemoved   []string         `json:"pr_keys_removed_vs_baseline"`
	Checks         map[string]bool  `json:"checks"`
	PROK           bool             `json:"pr_ok"`
	Seconds        float64          `json:"seconds"`
	Stages         *stageTimes      `json:"-"`
}

func fileSHA(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	return hex.EncodeToString(h.Sum(nil)), n, err
}

func parseTS(s string) (int64, bool) {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return 0, false
	}
	return t.UnixMicro(), true
}

func rawInt(m map[string]json.RawMessage, k string) *int64 {
	r, ok := m[k]
	if !ok {
		return nil
	}
	var v *int64
	if jsonUnmarshal(r, &v) != nil {
		return nil
	}
	return v
}
func rawBool(m map[string]json.RawMessage, k string) *bool {
	r, ok := m[k]
	if !ok {
		return nil
	}
	var v *bool
	if jsonUnmarshal(r, &v) != nil {
		return nil
	}
	return v
}
func rawStr(m map[string]json.RawMessage, k string) *string {
	r, ok := m[k]
	if !ok {
		return nil
	}
	var v *string
	if jsonUnmarshal(r, &v) != nil {
		return nil
	}
	return v
}
func rawTS(m map[string]json.RawMessage, k string) *int64 {
	s := rawStr(m, k)
	if s == nil {
		return nil
	}
	v, ok := parseTS(*s)
	if !ok {
		return nil
	}
	return &v
}

const topKeySample = 2000

// processHour: stream-decode one gz hour file into bronze, silver events, silver pull_requests and quarantine.
func processHour(hi hourInfo, lakeDir string) (*dqReport, error) {
	t0 := time.Now()
	sha, size, err := fileSHA(hi.File)
	if err != nil {
		return nil, err
	}
	rep := &dqReport{File: filepath.Base(hi.File), Key: hi.Key, SHA256: sha, Bytes: size,
		Quarantined: map[string]int64{}, TypeCounts: map[string]int64{}, Checks: map[string]bool{}}
	f, err := os.Open(hi.File)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return nil, err
	}

	bronze, err := newSink(filepath.Join(lakeDir, "bronze/events", hi.Key, "part.parquet"), bronzeSchema)
	if err != nil {
		return nil, err
	}
	silv, err := newSink(filepath.Join(lakeDir, "silver/events", hi.Key, "part.parquet"), silverEventsSchema)
	if err != nil {
		return nil, err
	}
	prs, err := newSink(filepath.Join(lakeDir, "silver/pull_requests", hi.Key, "part.parquet"), silverPRSchema)
	if err != nil {
		return nil, err
	}
	qpath := filepath.Join(lakeDir, "quarantine", hi.Key, "rejects.jsonl")
	os.MkdirAll(filepath.Dir(qpath), 0o755)
	qf, err := os.Create(qpath + ".tmp")
	if err != nil {
		return nil, err
	}
	qw := bufio.NewWriter(qf)
	var st stageTimes
	var curLine int64
	for _, s := range []*pqSink{bronze, silv, prs} {
		s.st = &st
	}
	quarantine := func(reason, id string, line []byte) {
		rep.Quarantined[reason]++
		var idv any
		if id != "" {
			idv = id
		}
		b, _ := json.Marshal(map[string]any{"reason": reason, "id": idv, "line_no": curLine, "raw": strings.ToValidUTF8(string(line), "�")})
		qw.Write(b)
		qw.WriteByte('\n')
	}

	lo, hiT := hi.Start.UnixMicro(), hi.Start.Add(time.Hour).UnixMicro()
	seen := make(map[int64]struct{}, 200000)
	topKeys, prKeys := map[string]bool{}, map[string]bool{}
	lc := &lineChunks{r: gz}
	clk := newLap()
	for {
		chunk, cerr := lc.next()
		st.Read += clk.lap()
		type pitem struct {
			line []byte
			ev   rawEvent
			bad  bool
			n    int64
		}
		parsed := make([]pitem, 0, len(chunk))
		for _, line := range chunk {
			if len(line) > 0 && !(len(line) == 1 && line[0] == '\n') {
				rep.LinesIn++
				var ev rawEvent
				// Go's encoding/json silently replaces invalid UTF-8 with U+FFFD; the frozen semantics say invalid UTF-8 = malformed_json.
				if err := jsonUnmarshal(line, &ev); err != nil || !utf8.Valid(line) {
					parsed = append(parsed, pitem{line: line, bad: true, n: rep.LinesIn})
					continue
				}
				parsed = append(parsed, pitem{line: line, ev: ev, n: rep.LinesIn})
			}
		}
		st.Parse += clk.lap()
		wbefore := st.Write
		for _, it := range parsed {
			line := it.line
			curLine = it.n
			if it.bad {
				quarantine("malformed_json", "", line)
				continue
			}
			ev := it.ev
			if rep.LinesIn <= topKeySample {
				var km map[string]json.RawMessage
				if jsonUnmarshal(line, &km) == nil {
					for k := range km {
						topKeys[k] = true
					}
				}
			}
			{
				id, perr := strconv.ParseInt(ev.ID, 10, 64)
				if perr != nil || ev.Type == "" || ev.CreatedAt == "" {
					quarantine("missing_required", ev.ID, line)
					continue
				}
				ts, ok := parseTS(ev.CreatedAt)
				if !ok {
					quarantine("bad_timestamp", ev.ID, line)
					continue
				}
				if ts < lo || ts >= hiT {
					quarantine("out_of_window", ev.ID, line)
					continue
				}
				if _, dup := seen[id]; dup {
					rep.DupInFile++
					continue
				}
				seen[id] = struct{}{}
				rep.RowsOK++
				rep.TypeCounts[ev.Type]++
				if ev.Actor.Login == "" || ev.Repo.Name == "" {
					rep.EmptyActorRepo++
				}
				var org *string
				if ev.Org != nil {
					o := ev.Org.Login
					org = &o
				} else {
					rep.OrgNull++
				}
				// bronze: typed envelope + raw payload
				bronze.i64(0, id)
				bronze.str(1, ev.Type)
				bronze.ts(2, ts)
				bronze.i64(3, ev.Actor.ID)
				bronze.str(4, ev.Actor.Login)
				bronze.i64(5, ev.Repo.ID)
				bronze.str(6, ev.Repo.Name)
				bronze.strOrNull(7, org)
				bronze.b(8, ev.Public)
				bronze.str(9, string(ev.Payload))
				if err := bronze.rowDone(); err != nil {
					return nil, err
				}
				var action *string
				if ev.Type == "PullRequestEvent" {
					var p prPayload
					if jsonUnmarshal(ev.Payload, &p) == nil {
						action = p.Action
					}
					rep.PREvents++
					for k := range p.PullRequest {
						prKeys[k] = true
					}
					m := p.PullRequest
					prs.i64(0, id)
					prs.ts(1, ts)
					prs.str(2, ev.Repo.Name)
					prs.strOrNull(3, p.Action)
					prs.i64OrNull(4, p.Number)
					merged := rawBool(m, "merged")
					add := rawInt(m, "additions")
					prs.bOrNull(5, merged)
					prs.i64OrNull(6, add)
					prs.i64OrNull(7, rawInt(m, "deletions"))
					prs.i64OrNull(8, rawInt(m, "changed_files"))
					prs.i64OrNull(9, rawInt(m, "commits"))
					prs.i64OrNull(10, rawInt(m, "comments"))
					prs.i64OrNull(11, rawInt(m, "review_comments"))
					prs.tsOrNull(12, rawTS(m, "created_at"))
					prs.tsOrNull(13, rawTS(m, "closed_at"))
					prs.bOrNull(14, rawBool(m, "draft"))
					prs.strOrNull(15, rawStr(m, "author_association"))
					if err := prs.rowDone(); err != nil {
						return nil, err
					}
					if p.Action != nil && *p.Action == "closed" {
						rep.PRClosed++
						if merged == nil || add == nil {
							rep.PRClosedNoFeat++
						}
					}
				} else if ev.Type != "PushEvent" {
					var a actionOnly
					if jsonUnmarshal(ev.Payload, &a) == nil {
						action = a.Action
					}
				}
				silv.i64(0, id)
				silv.str(1, ev.Type)
				silv.ts(2, ts)
				silv.str(3, ev.Actor.Login)
				silv.str(4, ev.Repo.Name)
				silv.strOrNull(5, org)
				silv.strOrNull(6, action)
				if err := silv.rowDone(); err != nil {
					return nil, err
				}
			}
		}
		st.Trans += clk.lap() - (st.Write - wbefore) // sink flushes inside transform count as write only
		if cerr != nil {
			return nil, cerr
		}
		if lc.eof {
			break
		}
	}
	tw0 := time.Now()
	for _, s := range []*pqSink{bronze, silv, prs} {
		if err := s.close(); err != nil {
			return nil, err
		}
	}
	st.Write += time.Since(tw0).Seconds()
	qw.Flush()
	qf.Sync()
	qf.Close()
	os.Rename(qpath+".tmp", qpath)
	syncDir(filepath.Dir(qpath))
	rep.TopKeys = sortedKeys(topKeys)
	rep.PRKeys = sortedKeys(prKeys)
	rep.Seconds = time.Since(t0).Seconds()
	rep.Stages = &st
	return rep, nil
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ---- state + incremental driver ----
type loadedFile struct {
	SHA256   string `json:"sha256"`
	Key      string `json:"key"`
	RowsOK   int64  `json:"rows_ok"`
	PROK     bool   `json:"pr_ok"`
	LoadedAt string `json:"loaded_at"`
}
type lakeState struct {
	Watermark  string                `json:"watermark"`
	Loaded     map[string]loadedFile `json:"loaded"`
	PRBaseline []string              `json:"pr_schema_baseline"`
}

func loadState(lakeDir string) *lakeState {
	st := &lakeState{Loaded: map[string]loadedFile{}}
	b, err := os.ReadFile(filepath.Join(lakeDir, "_state.json"))
	if err == nil {
		json.Unmarshal(b, st)
	}
	return st
}

func writeJSONAtomic(path string, v any) error {
	os.MkdirAll(filepath.Dir(path), 0o755)
	b, _ := json.MarshalIndent(v, "", " ")
	f, err := os.Create(path + ".tmp")
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	f.Close()
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func diffKeys(base, cur []string) (added, removed []string) {
	bm, cm := map[string]bool{}, map[string]bool{}
	for _, k := range base {
		bm[k] = true
	}
	for _, k := range cur {
		cm[k] = true
		if !bm[k] {
			added = append(added, k)
		}
	}
	for _, k := range base {
		if !cm[k] {
			removed = append(removed, k)
		}
	}
	return
}

type etlSummary struct {
	FilesSeen, FilesLoaded, FilesSkipped int
	RowsOK, Quarantined, DupInFile       int64
	HoursSeconds, GoldSeconds            float64
	Gold                                 goldStats
	DQFailedHours                        []string
	stages                               stageTimes
	hoursWall                            float64
}

func r6(v float64) float64 { return float64(int64(v*1e6+0.5)) / 1e6 }

func (s *etlSummary) stageTimesJSON() map[string]any {
	return map[string]any{"read_gunzip_s": r6(s.stages.Read), "parse_s": r6(s.stages.Parse), "transform_validate_s": r6(s.stages.Trans),
		"write_parquet_s": r6(s.stages.Write), "gold_s": r6(s.GoldSeconds), "hours_wall_s": r6(s.hoursWall),
		"note": "read/parse/transform/write are sums over hour workers (overlap in wall time); gold_s includes commit, gold and fsync"}
}

func runETL(rawFiles []string, lakeDir string, workers int, force bool) (*etlSummary, error) {
	st := loadState(lakeDir)
	var todo []hourInfo
	sum := &etlSummary{FilesSeen: len(rawFiles)}
	for _, p := range rawFiles {
		hi, err := parseHour(p)
		if err != nil {
			return nil, err
		}
		if lf, ok := st.Loaded[filepath.Base(p)]; ok && !force {
			if sha, _, _ := fileSHA(p); sha == lf.SHA256 {
				sum.FilesSkipped++ // idempotent: same file, same bytes, already loaded
				continue
			}
		}
		todo = append(todo, hi)
	}
	sort.Slice(todo, func(i, j int) bool { return todo[i].Start.Before(todo[j].Start) })

	t0 := time.Now()
	jobs := make(chan int)
	reps := make([]*dqReport, len(todo))
	errs := make([]error, len(todo))
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				reps[i], errs[i] = processHour(todo[i], lakeDir)
			}
		}()
	}
	for i := range todo {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	sum.HoursSeconds = time.Since(t0).Seconds()
	sum.hoursWall = sum.HoursSeconds
	for _, rep := range reps {
		if rep != nil && rep.Stages != nil {
			sum.stages.Read += rep.Stages.Read
			sum.stages.Parse += rep.Stages.Parse
			sum.stages.Trans += rep.Stages.Trans
			sum.stages.Write += rep.Stages.Write
		}
	}

	// sequential commit in hour order: drift vs baseline, DQ checks, state + watermark
	for i, rep := range reps {
		if errs[i] != nil {
			return nil, fmt.Errorf("%s: %w", todo[i].File, errs[i])
		}
		if len(st.PRBaseline) == 0 && len(rep.PRKeys) > 0 {
			st.PRBaseline = rep.PRKeys
		}
		rep.DriftAdded, rep.DriftRemoved = diffKeys(st.PRBaseline, rep.PRKeys)
		var q int64
		for _, v := range rep.Quarantined {
			q += v
		}
		rep.Checks["quarantine_rate_le_1pct"] = float64(q) <= 0.01*float64(rep.LinesIn)
		rep.Checks["empty_actor_repo_le_0.1pct"] = float64(rep.EmptyActorRepo) <= 0.001*float64(rep.RowsOK)
		rep.Checks["closed_pr_features_present_ge_95pct"] = rep.PRClosed == 0 || float64(rep.PRClosedNoFeat) <= 0.05*float64(rep.PRClosed)
		rep.Checks["pr_schema_no_removed_keys"] = len(rep.DriftRemoved) == 0
		rep.PROK = rep.Checks["closed_pr_features_present_ge_95pct"]
		if !rep.PROK {
			sum.DQFailedHours = append(sum.DQFailedHours, rep.Key)
		}
		if err := writeJSONAtomic(filepath.Join(lakeDir, "_dq", rep.Key, "dq.json"), rep); err != nil {
			return nil, err
		}
		st.Loaded[rep.File] = loadedFile{SHA256: rep.SHA256, Key: rep.Key, RowsOK: rep.RowsOK, PROK: rep.PROK, LoadedAt: time.Now().UTC().Format(time.RFC3339)}
		end := todo[i].Start.Add(time.Hour).Format(time.RFC3339)
		if end > st.Watermark {
			st.Watermark = end
		}
		sum.FilesLoaded++
		sum.RowsOK += rep.RowsOK
		sum.Quarantined += q
		sum.DupInFile += rep.DupInFile
		if err := writeJSONAtomic(filepath.Join(lakeDir, "_state.json"), st); err != nil {
			return nil, err
		}
	}
	if sum.FilesLoaded > 0 {
		t1 := time.Now()
		gs, err := buildGold(lakeDir)
		if err != nil {
			return nil, err
		}
		sum.Gold = *gs
		sum.GoldSeconds = time.Since(t1).Seconds()
	}
	return sum, nil
}

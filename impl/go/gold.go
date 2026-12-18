package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

var (
	repoSchema = arrow.NewSchema([]arrow.Field{
		{Name: "repo_name", Type: arrow.BinaryTypes.String},
		{Name: "push", Type: arrow.PrimitiveTypes.Int64},
		{Name: "pr", Type: arrow.PrimitiveTypes.Int64},
		{Name: "issues", Type: arrow.PrimitiveTypes.Int64},
		{Name: "comment", Type: arrow.PrimitiveTypes.Int64},
		{Name: "watch", Type: arrow.PrimitiveTypes.Int64},
		{Name: "fork", Type: arrow.PrimitiveTypes.Int64},
		{Name: "total", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	minuteSchema = arrow.NewSchema([]arrow.Field{
		{Name: "minute", Type: tsUTC},
		{Name: "events", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	prFeatSchema = arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "repo_name", Type: arrow.BinaryTypes.String},
		{Name: "merged", Type: arrow.FixedWidthTypes.Boolean},
		{Name: "additions", Type: arrow.PrimitiveTypes.Int64},
		{Name: "deletions", Type: arrow.PrimitiveTypes.Int64},
		{Name: "changed_files", Type: arrow.PrimitiveTypes.Int64},
		{Name: "commits", Type: arrow.PrimitiveTypes.Int64},
		{Name: "comments", Type: arrow.PrimitiveTypes.Int64},
		{Name: "review_comments", Type: arrow.PrimitiveTypes.Int64},
		{Name: "hours_open", Type: arrow.PrimitiveTypes.Float64},
		{Name: "hour", Type: arrow.PrimitiveTypes.Int32},
		{Name: "repo_events", Type: arrow.PrimitiveTypes.Int64},
		{Name: "is_member", Type: arrow.FixedWidthTypes.Boolean},
		{Name: "draft", Type: arrow.FixedWidthTypes.Boolean},
	}, nil)
)

type goldStats struct {
	EventsIn, EventsDeduped, CrossHourDups int64
	Repos, Minutes, PRFeatures             int64
	PRHoursExcluded                        int
}

var typeSlot = map[string]int{"PushEvent": 0, "PullRequestEvent": 1, "IssuesEvent": 2, "IssueCommentEvent": 3, "WatchEvent": 4, "ForkEvent": 5}

const usPerHour = 3600 * 1000000

// buildGold recomputes gold tables from all silver partitions (hour order), deduping event ids across hours.
func buildGold(lakeDir string) (*goldStats, error) {
	gs := &goldStats{}
	evFiles, _ := filepath.Glob(filepath.Join(lakeDir, "silver/events/dt=*/hour=*/part.parquet"))
	sort.Strings(evFiles)
	seen := make(map[int64]struct{}, 2_000_000)
	repos := map[string]*[7]int64{}
	minutes := map[int64]int64{}
	for _, p := range evFiles {
		t, err := readTable(p, []string{"id", "type", "repo_name", "created_at"})
		if err != nil {
			return nil, err
		}
		ids, typs, names, tss := colChunks(t, "id"), colChunks(t, "type"), colChunks(t, "repo_name"), colChunks(t, "created_at")
		for c := range ids {
			ia, ta, na, sa := ids[c].(*array.Int64), typs[c].(*array.String), names[c].(*array.String), tss[c].(*array.Timestamp)
			for i := 0; i < ia.Len(); i++ {
				gs.EventsIn++
				id := ia.Value(i)
				if _, d := seen[id]; d {
					gs.CrossHourDups++
					continue
				}
				seen[id] = struct{}{}
				gs.EventsDeduped++
				r := repos[na.Value(i)]
				if r == nil {
					r = new([7]int64)
					repos[na.Value(i)] = r
				}
				if s, ok := typeSlot[ta.Value(i)]; ok {
					r[s]++
				}
				r[6]++
				ts := int64(sa.Value(i))
				minutes[ts-ts%60_000_000]++
			}
		}
		t.Release()
	}
	// repo_activity
	names := make([]string, 0, len(repos))
	for k := range repos {
		names = append(names, k)
	}
	sort.Strings(names)
	rs, err := newSink(filepath.Join(lakeDir, "gold/repo_activity.parquet"), repoSchema)
	if err != nil {
		return nil, err
	}
	for _, n := range names {
		rs.str(0, n)
		for j := 0; j < 7; j++ {
			rs.i64(j+1, repos[n][j])
		}
		rs.rowDone()
	}
	if err := rs.close(); err != nil {
		return nil, err
	}
	gs.Repos = int64(len(names))
	// minute_rates
	mins := make([]int64, 0, len(minutes))
	for k := range minutes {
		mins = append(mins, k)
	}
	sort.Slice(mins, func(i, j int) bool { return mins[i] < mins[j] })
	ms, err := newSink(filepath.Join(lakeDir, "gold/minute_rates.parquet"), minuteSchema)
	if err != nil {
		return nil, err
	}
	for _, m := range mins {
		ms.ts(0, m)
		ms.i64(1, minutes[m])
		ms.rowDone()
	}
	if err := ms.close(); err != nil {
		return nil, err
	}
	gs.Minutes = int64(len(mins))

	// pr_features from silver pull_requests, only hours whose DQ passed the PR feature check
	prFiles, _ := filepath.Glob(filepath.Join(lakeDir, "silver/pull_requests/dt=*/hour=*/part.parquet"))
	sort.Strings(prFiles)
	type prRow struct {
		id                               int64
		repo                             string
		merged, member, draft            bool
		add, del, files, commits, cm, rc int64
		hoursOpen                        float64
		hour                             int32
	}
	var rows []prRow
	prSeen := map[int64]struct{}{}
	for _, p := range prFiles {
		key, _ := filepath.Rel(filepath.Join(lakeDir, "silver/pull_requests"), filepath.Dir(p))
		var dq struct {
			PROK bool `json:"pr_ok"`
		}
		b, err := os.ReadFile(filepath.Join(lakeDir, "_dq", key, "dq.json"))
		if err != nil || json.Unmarshal(b, &dq) != nil || !dq.PROK {
			gs.PRHoursExcluded++
			continue
		}
		cols := []string{"id", "created_at", "repo_name", "action", "merged", "additions", "deletions", "changed_files", "commits", "comments", "review_comments", "pr_created_at", "pr_closed_at", "draft", "author_association"}
		t, err := readTable(p, cols)
		if err != nil {
			return nil, err
		}
		ch := make([][]arrow.Array, len(cols))
		for i, c := range cols {
			ch[i] = colChunks(t, c)
		}
		for c := range ch[0] {
			id := ch[0][c].(*array.Int64)
			cat := ch[1][c].(*array.Timestamp)
			repo := ch[2][c].(*array.String)
			act := ch[3][c].(*array.String)
			mg := ch[4][c].(*array.Boolean)
			ints := make([]*array.Int64, 6)
			for k := 0; k < 6; k++ {
				ints[k] = ch[5+k][c].(*array.Int64)
			}
			pc, pcl := ch[11][c].(*array.Timestamp), ch[12][c].(*array.Timestamp)
			dr := ch[13][c].(*array.Boolean)
			aa := ch[14][c].(*array.String)
			for i := 0; i < id.Len(); i++ {
				if act.IsNull(i) || act.Value(i) != "closed" || mg.IsNull(i) || pc.IsNull(i) || pcl.IsNull(i) {
					continue
				}
				bad := false
				for k := 0; k < 6; k++ {
					if ints[k].IsNull(i) {
						bad = true
					}
				}
				if bad {
					continue
				}
				if _, d := prSeen[id.Value(i)]; d {
					continue
				}
				prSeen[id.Value(i)] = struct{}{}
				a := ""
				if !aa.IsNull(i) {
					a = aa.Value(i)
				}
				ts := int64(cat.Value(i))
				rows = append(rows, prRow{
					id: id.Value(i), repo: repo.Value(i), merged: mg.Value(i),
					member: a == "OWNER" || a == "MEMBER" || a == "COLLABORATOR",
					draft:  !dr.IsNull(i) && dr.Value(i),
					add:    ints[0].Value(i), del: ints[1].Value(i), files: ints[2].Value(i), commits: ints[3].Value(i), cm: ints[4].Value(i), rc: ints[5].Value(i),
					hoursOpen: float64(int64(pcl.Value(i))-int64(pc.Value(i))) / usPerHour,
					hour:      int32((ts / usPerHour) % 24),
				})
			}
		}
		t.Release()
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].id < rows[j].id })
	ps, err := newSink(filepath.Join(lakeDir, "gold/pr_features.parquet"), prFeatSchema)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		ps.i64(0, r.id)
		ps.str(1, r.repo)
		ps.b(2, r.merged)
		for k, v := range []int64{r.add, r.del, r.files, r.commits, r.cm, r.rc} {
			ps.i64(3+k, v)
		}
		ps.f64(9, r.hoursOpen)
		ps.i32(10, r.hour)
		var re int64
		if x := repos[r.repo]; x != nil {
			re = x[6]
		}
		ps.i64(11, re)
		ps.b(12, r.member)
		ps.b(13, r.draft)
		ps.rowDone()
	}
	if err := ps.close(); err != nil {
		return nil, err
	}
	gs.PRFeatures = int64(len(rows))
	return gs, nil
}

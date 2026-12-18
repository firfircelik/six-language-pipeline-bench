package main

import (
	"encoding/csv"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"gonum.org/v1/gonum/mat"
	"gonum.org/v1/gonum/stat"
)

func readF64(path string, cols []string) (map[string][]float64, error) {
	t, err := readTable(path, cols)
	if err != nil {
		return nil, err
	}
	defer t.Release()
	out := map[string][]float64{}
	for _, c := range cols {
		var v []float64
		for _, a := range colChunks(t, c) {
			switch x := a.(type) {
			case *array.Int64:
				for i := 0; i < x.Len(); i++ {
					v = append(v, float64(x.Value(i)))
				}
			case *array.Int32:
				for i := 0; i < x.Len(); i++ {
					v = append(v, float64(x.Value(i)))
				}
			case *array.Float64:
				v = append(v, x.Float64Values()...)
			case *array.Boolean:
				for i := 0; i < x.Len(); i++ {
					if x.Value(i) {
						v = append(v, 1)
					} else {
						v = append(v, 0)
					}
				}
			case *array.Timestamp:
				for i := 0; i < x.Len(); i++ {
					v = append(v, float64(x.Value(i)))
				}
			}
		}
		out[c] = v
	}
	return out, nil
}

// quantile7 = numpy default ("linear", Hyndman-Fan type 7). gonum's stat.LinInterp is a different definition.
func quantile7(sorted []float64, p float64) float64 {
	h := (float64(len(sorted)) - 1) * p
	lo := math.Floor(h)
	i := int(lo)
	if i+1 >= len(sorted) {
		return sorted[len(sorted)-1]
	}
	return sorted[i] + (h-lo)*(sorted[i+1]-sorted[i])
}

func ranks(x []float64) []float64 {
	idx := make([]int, len(x))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool { return x[idx[a]] < x[idx[b]] })
	r := make([]float64, len(x))
	for i := 0; i < len(idx); {
		j := i
		for j+1 < len(idx) && x[idx[j+1]] == x[idx[i]] {
			j++
		}
		avg := float64(i+j)/2 + 1
		for k := i; k <= j; k++ {
			r[idx[k]] = avg
		}
		i = j + 1
	}
	return r
}

func log1pAll(x []float64) []float64 {
	o := make([]float64, len(x))
	for i, v := range x {
		o[i] = math.Log1p(v)
	}
	return o
}

func aucScore(y, s []float64) float64 {
	r := ranks(s)
	var npos, sumR float64
	for i, v := range y {
		if v == 1 {
			npos++
			sumR += r[i]
		}
	}
	nneg := float64(len(y)) - npos
	return (sumR - npos*(npos+1)/2) / (npos * nneg)
}

func sigmoid(z float64) float64 { return 1 / (1 + math.Exp(-z)) }

// logisticIRLS fits an unregularized logistic regression with Newton/IRLS. X includes the intercept column.
func logisticIRLS(X [][]float64, y []float64, maxIter int) ([]float64, int) {
	p := len(X[0])
	beta := make([]float64, p)
	it := 0
	for it = 1; it <= maxIter; it++ {
		H := mat.NewSymDense(p, nil)
		g := mat.NewVecDense(p, nil)
		h := make([]float64, p*p)
		gv := make([]float64, p)
		for i, xi := range X {
			z := 0.0
			for j := 0; j < p; j++ {
				z += xi[j] * beta[j]
			}
			mu := sigmoid(z)
			w := mu * (1 - mu)
			for j := 0; j < p; j++ {
				gv[j] += xi[j] * (y[i] - mu)
				for k := j; k < p; k++ {
					h[j*p+k] += w * xi[j] * xi[k]
				}
			}
		}
		for j := 0; j < p; j++ {
			g.SetVec(j, gv[j])
			for k := j; k < p; k++ {
				H.SetSym(j, k, h[j*p+k])
			}
		}
		var ch mat.Cholesky
		if !ch.Factorize(H) {
			break
		}
		var d mat.VecDense
		if err := ch.SolveVecTo(&d, g); err != nil {
			break
		}
		maxd := 0.0
		for j := 0; j < p; j++ {
			beta[j] += d.AtVec(j)
			maxd = math.Max(maxd, math.Abs(d.AtVec(j)))
		}
		if maxd < 1e-10 {
			break
		}
	}
	return beta, it
}

func standardize(cols [][]float64, train []bool) [][]float64 {
	out := make([][]float64, len(cols))
	for c, v := range cols {
		var s, ss, n float64
		for i, x := range v {
			if train[i] {
				s += x
				n++
			}
		}
		m := s / n
		for i, x := range v {
			if train[i] {
				ss += (x - m) * (x - m)
			}
		}
		sd := math.Sqrt(ss / n) // population std, like sklearn StandardScaler
		o := make([]float64, len(v))
		for i, x := range v {
			o[i] = (x - m) / sd
		}
		out[c] = o
	}
	return out
}

func kmeansLloyd(X [][]float64, init [][]float64, maxIter int) ([][]float64, []int, float64, int) {
	k, d := len(init), len(X[0])
	C := make([][]float64, k)
	for i := range init {
		C[i] = append([]float64(nil), init[i]...)
	}
	labels := make([]int, len(X))
	for i := range labels {
		labels[i] = -1
	}
	assign := func() bool {
		changed := false
		for i, x := range X {
			best, bd := 0, math.Inf(1)
			for c := 0; c < k; c++ {
				s := 0.0
				for j := 0; j < d; j++ {
					t := x[j] - C[c][j]
					s += t * t
				}
				if s < bd {
					bd, best = s, c
				}
			}
			if labels[i] != best {
				changed = true
				labels[i] = best
			}
		}
		return changed
	}
	it := 0
	for it = 1; it <= maxIter; it++ {
		if !assign() && it > 1 {
			break
		}
		sum := make([][]float64, k)
		cnt := make([]float64, k)
		for c := range sum {
			sum[c] = make([]float64, d)
		}
		for i, x := range X {
			cnt[labels[i]]++
			for j := 0; j < d; j++ {
				sum[labels[i]][j] += x[j]
			}
		}
		for c := 0; c < k; c++ {
			if cnt[c] > 0 {
				for j := 0; j < d; j++ {
					C[c][j] = sum[c][j] / cnt[c]
				}
			}
		}
	}
	assign()
	in := 0.0
	for i, x := range X {
		for j := 0; j < d; j++ {
			t := x[j] - C[labels[i]][j]
			in += t * t
		}
	}
	return C, labels, in, it
}

type descStat struct {
	Mean float64 `json:"mean"`
	Std  float64 `json:"std"`
	Q25  float64 `json:"q25"`
	Q50  float64 `json:"q50"`
	Q75  float64 `json:"q75"`
}

func runDS(lakeDir, outDir, initPath string) (map[string]any, error) {
	out := map[string]any{"lang": "go"}
	stages := map[string]float64{}
	t := time.Now()
	pr, err := readF64(filepath.Join(lakeDir, "gold/pr_features.parquet"),
		[]string{"id", "merged", "additions", "deletions", "changed_files", "commits", "comments", "review_comments", "hours_open", "hour", "repo_events", "is_member", "draft"})
	if err != nil {
		return nil, err
	}
	ra, err := readF64(filepath.Join(lakeDir, "gold/repo_activity.parquet"), []string{"push", "pr", "issues", "comment", "watch", "fork", "total"})
	if err != nil {
		return nil, err
	}
	var raNames []string
	if nt, err := readTable(filepath.Join(lakeDir, "gold/repo_activity.parquet"), []string{"repo_name"}); err == nil {
		for _, a := range colChunks(nt, "repo_name") {
			switch sa := a.(type) { // inputs may carry string or large_string (Polars writes large_string)
			case *array.String:
				for i := 0; i < sa.Len(); i++ {
					raNames = append(raNames, sa.Value(i))
				}
			case *array.LargeString:
				for i := 0; i < sa.Len(); i++ {
					raNames = append(raNames, sa.Value(i))
				}
			}
		}
		nt.Release()
	} else {
		return nil, err
	}
	mr, err := readF64(filepath.Join(lakeDir, "gold/minute_rates.parquet"), []string{"minute", "events"})
	if err != nil {
		return nil, err
	}
	stages["read_s"] = time.Since(t).Seconds()
	n := len(pr["id"])
	out["n_pr"] = n

	// descriptive + correlations
	t = time.Now()
	desc := map[string]descStat{}
	for _, c := range []string{"additions", "deletions", "changed_files", "commits", "comments", "hours_open"} {
		s := append([]float64(nil), pr[c]...)
		sort.Float64s(s)
		desc[c] = descStat{stat.Mean(s, nil), stat.StdDev(s, nil), quantile7(s, .25), quantile7(s, .5), quantile7(s, .75)}
	}
	out["desc"] = desc
	size := make([]float64, n)
	for i := range size {
		size[i] = math.Log1p(pr["additions"][i] + pr["deletions"][i])
	}
	pairs := map[string][2][]float64{
		"log_size__hours_open":   {size, pr["hours_open"]},
		"commits__changed_files": {pr["commits"], pr["changed_files"]},
		"comments__hours_open":   {pr["comments"], pr["hours_open"]},
	}
	corr := map[string]map[string]float64{}
	for k, v := range pairs {
		corr[k] = map[string]float64{"pearson": stat.Correlation(v[0], v[1], nil), "spearman": stat.Correlation(ranks(v[0]), ranks(v[1]), nil)}
	}
	out["corr"] = corr
	stages["desc_corr_s"] = time.Since(t).Seconds()

	// OLS: log1p(hours_open) ~ log1p(size features)
	t = time.Now()
	feat := []string{"additions", "deletions", "changed_files", "commits", "comments", "review_comments"}
	X := mat.NewDense(n, len(feat)+1, nil)
	y := mat.NewVecDense(n, nil)
	for i := 0; i < n; i++ {
		X.Set(i, 0, 1)
		for j, f := range feat {
			X.Set(i, j+1, math.Log1p(pr[f][i]))
		}
		y.SetVec(i, math.Log1p(pr["hours_open"][i]))
	}
	var qr mat.QR
	qr.Factorize(X)
	var b mat.VecDense
	if err := qr.SolveVecTo(&b, false, y); err != nil {
		return nil, err
	}
	var yhat mat.VecDense
	yhat.MulVec(X, &b)
	ym := stat.Mean(y.RawVector().Data, nil)
	var ssr, sst float64
	for i := 0; i < n; i++ {
		r := y.AtVec(i) - yhat.AtVec(i)
		ssr += r * r
		sst += (y.AtVec(i) - ym) * (y.AtVec(i) - ym)
	}
	coef := map[string]float64{"intercept": b.AtVec(0)}
	for j, f := range feat {
		coef["log1p_"+f] = b.AtVec(j + 1)
	}
	out["ols"] = map[string]any{"coef": coef, "r2": 1 - ssr/sst}
	stages["ols_s"] = time.Since(t).Seconds()

	// logistic regression: merged ~ features, split by id % 5 == 0 -> test
	t = time.Now()
	lfeat := [][]float64{}
	lnames := []string{}
	for _, f := range feat {
		lfeat = append(lfeat, log1pAll(pr[f]))
		lnames = append(lnames, "log1p_"+f)
	}
	lfeat = append(lfeat, log1pAll(pr["repo_events"]), pr["is_member"], pr["draft"])
	hs, hc := make([]float64, n), make([]float64, n)
	for i := range hs {
		hs[i] = math.Sin(2 * math.Pi * pr["hour"][i] / 24)
		hc[i] = math.Cos(2 * math.Pi * pr["hour"][i] / 24)
	}
	lfeat = append(lfeat, hs, hc)
	lnames = append(lnames, "log1p_repo_events", "is_member", "draft", "hour_sin", "hour_cos")
	train := make([]bool, n)
	for i := range train {
		train[i] = int64(pr["id"][i])%5 != 0
	}
	Z := standardize(lfeat, train)
	var Xtr, Xte [][]float64
	var ytr, yte []float64
	for i := 0; i < n; i++ {
		row := make([]float64, len(Z)+1)
		row[0] = 1
		for j := range Z {
			row[j+1] = Z[j][i]
		}
		if train[i] {
			Xtr = append(Xtr, row)
			ytr = append(ytr, pr["merged"][i])
		} else {
			Xte = append(Xte, row)
			yte = append(yte, pr["merged"][i])
		}
	}
	beta, iters := logisticIRLS(Xtr, ytr, 100)
	score := make([]float64, len(Xte))
	var correct, pos float64
	for i, x := range Xte {
		z := 0.0
		for j := range x {
			z += x[j] * beta[j]
		}
		score[i] = sigmoid(z)
		pred := 0.0
		if score[i] >= 0.5 {
			pred = 1
		}
		if pred == yte[i] {
			correct++
		}
		pos += yte[i]
	}
	lc := map[string]float64{"intercept": beta[0]}
	for j, nm := range lnames {
		lc[nm] = beta[j+1]
	}
	out["logit"] = map[string]any{"coef_std": lc, "iters": iters, "n_train": len(ytr), "n_test": len(yte),
		"test_auc": aucScore(yte, score), "test_accuracy": correct / float64(len(yte)),
		"test_majority_baseline": math.Max(pos, float64(len(yte))-pos) / float64(len(yte)), "test_merged_rate": pos / float64(len(yte))}
	stages["logit_s"] = time.Since(t).Seconds()

	// k-means on repo activity profiles (repos with >= 20 events in window)
	t = time.Now()
	kc := []string{"push", "pr", "issues", "comment", "watch", "fork"}
	var sel []int
	for i, v := range ra["total"] {
		if v >= 20 {
			sel = append(sel, i)
		}
	}
	kcols := make([][]float64, len(kc))
	all := make([]bool, len(sel))
	for i := range all {
		all[i] = true
	}
	for j, c := range kc {
		v := make([]float64, len(sel))
		for i, r := range sel {
			v[i] = math.Log1p(ra[c][r])
		}
		kcols[j] = v
	}
	KZ := standardize(kcols, all)
	KX := make([][]float64, len(sel))
	for i := range KX {
		KX[i] = make([]float64, len(kc))
		for j := range kc {
			KX[i][j] = KZ[j][i]
		}
	}
	m := len(KX)
	init, err := readCentersCSV(initPath)
	if err != nil {
		return nil, err
	}
	C, labels, inertia, kit := kmeansLloyd(KX, init, 50)
	sizes := make([]int, 5)
	for _, l := range labels {
		sizes[l]++
	}
	ord := []int{0, 1, 2, 3, 4}
	sort.Slice(ord, func(a, b int) bool { return C[ord[a]][0] < C[ord[b]][0] })
	var sc [][]float64
	var ss []int
	for _, o := range ord {
		sc = append(sc, C[o])
		ss = append(ss, sizes[o])
	}
	rank := make([]int, 5)
	for r, o := range ord {
		rank[o] = r
	}
	lf, err := os.Create(filepath.Join(outDir, "kmeans_labels.csv"))
	if err != nil {
		return nil, err
	}
	cw := csv.NewWriter(lf)
	cw.Write([]string{"repo_name", "cluster"})
	for i, r := range sel {
		cw.Write([]string{raNames[r], strconv.Itoa(rank[labels[i]])})
	}
	cw.Flush()
	lf.Close()
	out["kmeans"] = map[string]any{"n_repos": m, "centers_std": sc, "sizes": ss, "inertia": inertia, "iters": kit}
	stages["kmeans_s"] = time.Since(t).Seconds()

	// anomaly detection: robust z-score (MAD) on per-minute event counts
	t = time.Now()
	ev := mr["events"]
	s := append([]float64(nil), ev...)
	sort.Float64s(s)
	med := quantile7(s, .5)
	dev := make([]float64, len(ev))
	for i, v := range ev {
		dev[i] = math.Abs(v - med)
	}
	sort.Float64s(dev)
	mad := quantile7(dev, .5)
	var flagged []map[string]any
	for i, v := range ev {
		z := (v - med) / (1.4826 * mad)
		if math.Abs(z) > 3.5 {
			flagged = append(flagged, map[string]any{"minute": time.UnixMicro(int64(mr["minute"][i])).UTC().Format(time.RFC3339), "events": v, "z": z})
		}
	}
	out["anomaly"] = map[string]any{"minutes": len(ev), "median": med, "mad": mad, "n_flagged": len(flagged), "flagged": flagged}
	stages["anomaly_s"] = time.Since(t).Seconds()
	out["stages"] = stages
	return out, nil
}

// readCentersCSV reads the frozen k-means initial centers (5 rows x 6 columns, standardized space, no header).
func readCentersCSV(path string) ([][]float64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	recs, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, err
	}
	out := make([][]float64, len(recs))
	for i, r := range recs {
		for _, c := range r {
			v, err := strconv.ParseFloat(c, 64)
			if err != nil {
				return nil, err
			}
			out[i] = append(out[i], v)
		}
	}
	return out, nil
}

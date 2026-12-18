package javadata;

import com.fasterxml.jackson.databind.JsonNode;
import javadata.Pq.Sink;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;

import static javadata.Pq.T.*;

/** Gold tables rebuilt from ALL silver partitions (dedupe by id across hours: earliest partition wins, then file order). */
final class Gold {
    static final class FileData { long[] id = new long[1 << 16]; long[] ts = new long[1 << 16]; byte[] ty = new byte[1 << 16]; int[] rl = new int[1 << 16]; int n; final ArrayList<String> dict = new ArrayList<>(); }
    record PrRow(long id, String repo, boolean merged, long[] ints, double hours, int hour, boolean member, boolean draft) {}

    static int typeCode(String t) {
        return switch (t) { case "PushEvent" -> 0; case "PullRequestEvent" -> 1; case "IssuesEvent" -> 2; case "IssueCommentEvent" -> 3; case "WatchEvent" -> 4; case "ForkEvent" -> 5; default -> 6; };
    }

    static <T> List<T> parallel(List<Callable<T>> jobs, int workers) throws Exception {
        ExecutorService ex = Executors.newFixedThreadPool(Math.max(1, Math.min(workers, Math.max(1, jobs.size()))));
        try {
            List<Future<T>> fs = new ArrayList<>();
            for (Callable<T> j : jobs) fs.add(ex.submit(j));
            List<T> out = new ArrayList<>();
            for (Future<T> f : fs) out.add(f.get());
            return out;
        } catch (ExecutionException e) { throw e.getCause() instanceof Exception c ? c : e; }
        finally { ex.shutdown(); }
    }

    static FileData readEvents(Path f) throws IOException {
        FileData d = new FileData(); HashMap<String, Integer> idx = new HashMap<>();
        Pq.read(f, Pq.cols("id", I64, "type", STR, "repo_name", STR, "created_at", TS), g -> {
            if (d.n == d.id.length) { int m = d.n * 2; d.id = Arrays.copyOf(d.id, m); d.ts = Arrays.copyOf(d.ts, m); d.ty = Arrays.copyOf(d.ty, m); d.rl = Arrays.copyOf(d.rl, m); }
            d.id[d.n] = Pq.lng(g, 0); d.ty[d.n] = (byte) typeCode(Pq.str(g, 1)); d.ts[d.n] = Pq.lng(g, 3);
            String rn = Pq.str(g, 2);
            if (rn == null) d.rl[d.n] = -1;
            else { Integer k = idx.get(rn); if (k == null) { k = d.dict.size(); d.dict.add(rn); idx.put(rn, k); } d.rl[d.n] = k; }
            d.n++;
        });
        return d;
    }

    static List<PrRow> readPr(Path f) throws IOException {
        List<PrRow> out = new ArrayList<>();
        Pq.read(f, Pq.cols("id", I64, "created_at", TS, "repo_name", STR, "action", STR, "merged", BOOL, "additions", I64, "deletions", I64, "changed_files", I64,
            "commits", I64, "comments", I64, "review_comments", I64, "pr_created_at", TS, "pr_closed_at", TS, "draft", BOOL, "author_association", STR), g -> {
            String act = Pq.str(g, 3); Boolean mg = Pq.bool(g, 4); Long pc = Pq.lng(g, 11), pcl = Pq.lng(g, 12);
            if (!"closed".equals(act) || mg == null || pc == null || pcl == null) return;
            long[] x = new long[6];
            for (int j = 0; j < 6; j++) { Long v = Pq.lng(g, 5 + j); if (v == null) return; x[j] = v; }
            String aa = Pq.str(g, 14); Boolean dr = Pq.bool(g, 13);
            long ca = Pq.lng(g, 1);
            out.add(new PrRow(Pq.lng(g, 0), Pq.str(g, 2), mg, x, (pcl - pc) / 3.6e9, (int) Math.floorMod(Math.floorDiv(ca, 3_600_000_000L), 24L),
                "OWNER".equals(aa) || "MEMBER".equals(aa) || "COLLABORATOR".equals(aa), dr != null && dr));
        });
        return out;
    }

    static Map<String, Object> build(Path lake, int workers) throws Exception {
        var parts = Pq.partitions(lake.resolve("silver/events"));
        List<Callable<FileData>> jobs = new ArrayList<>();
        for (var p : parts) jobs.add(() -> readEvents(p.getValue()));
        List<FileData> data = parallel(jobs, workers);
        Etl.LongSet seen = new Etl.LongSet();
        HashMap<String, Integer> names = new HashMap<>(); ArrayList<String> nameList = new ArrayList<>();
        nameList.add(null);                                     // index 0 = NULL repo_name
        long[] cnt = new long[7 * 1024]; int nNames = 1;
        HashMap<Long, long[]> minute = new HashMap<>(); long lastM = Long.MIN_VALUE; long[] lastC = null;
        long eventsIn = 0, dedup = 0;
        for (int fi = 0; fi < data.size(); fi++) {
            FileData d = data.get(fi);
            int[] map = new int[d.dict.size()]; Arrays.fill(map, -1);
            for (int i = 0; i < d.n; i++) {
                eventsIn++;
                if (!seen.add(d.id[i])) continue;
                dedup++;
                int gi;
                if (d.rl[i] < 0) gi = 0;
                else {
                    gi = map[d.rl[i]];
                    if (gi < 0) {
                        String nm = d.dict.get(d.rl[i]); Integer k = names.get(nm);
                        if (k == null) { k = nNames++; names.put(nm, k); nameList.add(nm); if (nNames * 7 > cnt.length) cnt = Arrays.copyOf(cnt, cnt.length * 2); }
                        gi = k; map[d.rl[i]] = gi;
                    }
                }
                int t = d.ty[i];
                if (t < 6) cnt[gi * 7 + t]++;
                cnt[gi * 7 + 6]++;
                long ts = d.ts[i], m = ts - Math.floorMod(ts, 60_000_000L);
                if (m != lastM) { lastC = minute.computeIfAbsent(m, k -> new long[1]); lastM = m; }
                lastC[0]++;
            }
            data.set(fi, null);
        }
        Files.createDirectories(lake.resolve("gold"));
        // repo_activity (NULL name first, then by name)
        Integer[] ord = new Integer[nNames]; for (int i = 0; i < nNames; i++) ord[i] = i;
        Arrays.sort(ord, (a, b) -> a == 0 ? (b == 0 ? 0 : -1) : b == 0 ? 1 : nameList.get(a).compareTo(nameList.get(b)));
        int emitted = 0;
        try (Sink w = new Sink(lake.resolve("gold/repo_activity.parquet"), Pq.cols("repo_name", STR, "push", I64, "pr", I64, "issues", I64, "comment", I64, "watch", I64, "fork", I64, "total", I64))) {
            for (int gi : ord) {
                if (gi == 0 && cnt[6] == 0) continue;          // NULL name never seen
                emitted++;
                w.row.str(0, nameList.get(gi));
                for (int j = 0; j < 7; j++) w.row.i64(j + 1, cnt[gi * 7 + j]);
                w.end();
            }
        }
        long[] mk = minute.keySet().stream().mapToLong(Long::longValue).sorted().toArray();
        try (Sink w = new Sink(lake.resolve("gold/minute_rates.parquet"), Pq.cols("minute", TS, "events", I64))) {
            for (long m : mk) { w.row.i64(0, m); w.row.i64(1, minute.get(m)[0]); w.end(); }
        }
        // pr_features from PR partitions whose hour passed the PR feature check
        List<Callable<List<PrRow>>> pj = new ArrayList<>();
        for (var p : Pq.partitions(lake.resolve("silver/pull_requests"))) {
            JsonNode dq = Etl.OM.readTree(lake.resolve("_dq").resolve(p.getKey()).resolve("dq.json").toFile());
            if (dq.path("pr_ok").asBoolean(false)) pj.add(() -> readPr(p.getValue()));
        }
        Etl.LongSet pseen = new Etl.LongSet(); List<PrRow> rows = new ArrayList<>();
        for (List<PrRow> l : parallel(pj, workers)) for (PrRow r : l) if (pseen.add(r.id)) rows.add(r);
        rows.sort(Comparator.comparingLong(PrRow::id));
        try (Sink w = new Sink(lake.resolve("gold/pr_features.parquet"), Pq.cols("id", I64, "repo_name", STR, "merged", BOOL, "additions", I64, "deletions", I64, "changed_files", I64,
            "commits", I64, "comments", I64, "review_comments", I64, "hours_open", F64, "hour", I32, "repo_events", I64, "is_member", BOOL, "draft", BOOL))) {
            for (PrRow r : rows) {
                Pq.Row x = w.row;
                x.i64(0, r.id); x.str(1, r.repo); x.bool(2, r.merged);
                for (int j = 0; j < 6; j++) x.i64(3 + j, r.ints[j]);
                x.f64(9, r.hours); x.i64(10, r.hour);
                int gi = r.repo == null ? 0 : names.getOrDefault(r.repo, -1);
                x.i64(11, gi < 0 ? 0 : cnt[gi * 7 + 6]); x.bool(12, r.member); x.bool(13, r.draft);
                w.end();
            }
        }
        LinkedHashMap<String, Object> out = new LinkedHashMap<>();
        out.put("events_in", eventsIn); out.put("events_deduped", dedup); out.put("repos", emitted); out.put("pr_features", rows.size());
        return out;
    }
}

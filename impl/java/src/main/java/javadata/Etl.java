package javadata;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.SerializationFeature;
import javadata.Pq.Sink;

import java.io.*;
import java.math.BigInteger;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

import static javadata.Pq.T.*;

/** ETL stage: gz NDJSON -> bronze/silver Parquet per hour (parallel across hour files), sequential commit (DQ, drift, state), then gold.
 *  Semantics: SEMANTICS.md section 2 (Python reference). JSON: Jackson streaming parser (byte[] input), payload kept verbatim from byte offsets. */
final class Etl {
    static final int TOPKEY_SAMPLE = 2000;
    static final long HOUR_US = 3_600_000_000L;
    static final ObjectMapper OM = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
    static final JsonFactory JF = JsonFactory.builder().streamReadConstraints(
        StreamReadConstraints.builder().maxStringLength(Integer.MAX_VALUE).maxNestingDepth(1000).maxNumberLength(100000).build()).build();
    static final Pq.Col[] BRONZE = Pq.cols("id", I64, "type", STR, "created_at", TS, "actor_id", I64, "actor_login", STR, "repo_id", I64,
        "repo_name", STR, "org_login", STR, "public", BOOL, "payload", STR);
    static final Pq.Col[] SILVER = Pq.cols("id", I64, "type", STR, "created_at", TS, "actor_login", STR, "repo_name", STR, "org_login", STR, "action", STR);
    static final Pq.Col[] PR = Pq.cols("id", I64, "created_at", TS, "repo_name", STR, "action", STR, "number", I64, "merged", BOOL, "additions", I64,
        "deletions", I64, "changed_files", I64, "commits", I64, "comments", I64, "review_comments", I64, "pr_created_at", TS, "pr_closed_at", TS,
        "draft", BOOL, "author_association", STR);
    static final Pattern NAME = Pattern.compile("^(\\d{4}-\\d{2}-\\d{2})-(\\d{1,2})\\.json\\.gz$");
    static final long NULL_TS = Long.MIN_VALUE;

    // ---------- small utilities ----------
    static final class LongSet {
        long[] t = new long[1 << 16]; boolean[] u = new boolean[1 << 16]; int n;
        boolean add(long k) {
            if (n * 2 >= t.length) grow();
            long h = k * 0x9E3779B97F4A7C15L; int m = t.length - 1, i = (int) ((h ^ (h >>> 32)) & m);
            while (u[i]) { if (t[i] == k) return false; i = (i + 1) & m; }
            u[i] = true; t[i] = k; n++; return true;
        }
        void grow() {
            long[] ot = t; boolean[] ou = u; t = new long[ot.length * 2]; u = new boolean[ot.length * 2]; n = 0;
            for (int i = 0; i < ot.length; i++) if (ou[i]) add(ot[i]);
        }
    }

    /** strict UTF-8 (RFC 3629): rejects overlongs, surrogates, > U+10FFFF, truncated sequences */
    static boolean validUtf8(byte[] b, int s, int e) {
        int i = s;
        while (i < e) {
            int c = b[i];
            if (c >= 0) { i++; continue; }
            int c0 = c & 0xFF;
            if (c0 >= 0xC2 && c0 <= 0xDF) { if (i + 1 >= e || (b[i + 1] & 0xC0) != 0x80) return false; i += 2; }
            else if (c0 >= 0xE0 && c0 <= 0xEF) {
                if (i + 2 >= e) return false;
                int c1 = b[i + 1] & 0xFF, c2 = b[i + 2] & 0xFF;
                if ((c1 & 0xC0) != 0x80 || (c2 & 0xC0) != 0x80) return false;
                if (c0 == 0xE0 && c1 < 0xA0) return false;
                if (c0 == 0xED && c1 >= 0xA0) return false;
                i += 3;
            } else if (c0 >= 0xF0 && c0 <= 0xF4) {
                if (i + 3 >= e) return false;
                int c1 = b[i + 1] & 0xFF, c2 = b[i + 2] & 0xFF, c3 = b[i + 3] & 0xFF;
                if ((c1 & 0xC0) != 0x80 || (c2 & 0xC0) != 0x80 || (c3 & 0xC0) != 0x80) return false;
                if (c0 == 0xF0 && c1 < 0x90) return false;
                if (c0 == 0xF4 && c1 >= 0x90) return false;
                i += 4;
            } else return false;
        }
        return true;
    }

    /** RFC 3339 with offset -> UTC microseconds, NULL_TS when not parseable */
    static long toUs(String s) {
        int n = s.length();
        if (n < 20) return NULL_TS;
        int y = dig(s, 0, 4), mo = dig(s, 5, 2), d = dig(s, 8, 2), h = dig(s, 11, 2), mi = dig(s, 14, 2), se = dig(s, 17, 2);
        if (y < 0 || mo < 0 || d < 0 || h < 0 || mi < 0 || se < 0) return NULL_TS;
        if (s.charAt(4) != '-' || s.charAt(7) != '-' || s.charAt(13) != ':' || s.charAt(16) != ':') return NULL_TS;
        char tc = s.charAt(10);
        if (tc != 'T' && tc != 't' && tc != ' ') return NULL_TS;
        if (mo < 1 || mo > 12 || d < 1 || h > 23 || mi > 59 || se > 59) return NULL_TS;
        int dim = java.time.YearMonth.of(Math.max(y, 1), mo).lengthOfMonth();
        if (y == 0) dim = (mo == 2) ? 29 : dim;   // year 0 is a leap year in the proleptic calendar
        if (d > dim) return NULL_TS;
        int p = 19; long frac = 0;
        if (s.charAt(p) == '.') {
            int q = p + 1, k = 0;
            while (q < n && s.charAt(q) >= '0' && s.charAt(q) <= '9') { if (k < 6) { frac = frac * 10 + (s.charAt(q) - '0'); } k++; q++; }
            if (k == 0) return NULL_TS;
            for (int z = Math.min(k, 6); z < 6; z++) frac *= 10;
            p = q;
        }
        if (p >= n) return NULL_TS;
        long off;
        char z = s.charAt(p);
        if ((z == 'Z' || z == 'z') && p == n - 1) off = 0;
        else if ((z == '+' || z == '-') && p + 6 == n && s.charAt(p + 3) == ':') {
            int oh = dig(s, p + 1, 2), om = dig(s, p + 4, 2);
            if (oh < 0 || om < 0 || oh > 23 || om > 59) return NULL_TS;
            off = (z == '-' ? -1 : 1) * (oh * 3600L + om * 60L);
        } else return NULL_TS;
        long days = LocalDate.of(Math.max(y, 1), mo, 1).toEpochDay();
        if (y == 0) days = LocalDate.of(1, mo, 1).toEpochDay() - 366;   // 0000 is a leap year: shift by its length
        days += d - 1;
        return ((days * 86400L + h * 3600L + mi * 60L + se - off) * 1_000_000L) + frac;
    }
    static int dig(String s, int at, int len) {
        int v = 0;
        for (int i = 0; i < len; i++) { char c = s.charAt(at + i); if (c < '0' || c > '9') return -1; v = v * 10 + (c - '0'); }
        return v;
    }
    static String fmtUs(long us) { return DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC).format(Instant.ofEpochSecond(Math.floorDiv(us, 1_000_000L))); }

    static boolean truthy(Object v) {
        if (v == null) return false;
        if (v instanceof Boolean b) return b;
        if (v instanceof String s) return !s.isEmpty();
        if (v instanceof Long l) return l != 0;
        if (v instanceof BigInteger bi) return bi.signum() != 0;
        if (v instanceof Double d) return d != 0.0;
        if (v instanceof Map<?, ?> m) return !m.isEmpty();
        if (v instanceof List<?> l) return !l.isEmpty();
        return true;
    }
    static Long asInt(Object v) { return v instanceof Long l ? l : null; }                 // bool, float, > int64 -> NULL (SEMANTICS 1)
    static Boolean asBool(Object v) { return v instanceof Boolean b ? b : null; }
    static String asStr(Object v) { return v instanceof String s ? s : null; }
    /** dict.get(key, default) with Python semantics: missing -> default, null -> null */
    static String getStr(Map<?, ?> m, String k, String dflt) { if (m == null || !m.containsKey(k)) return dflt; return asStr(m.get(k)); }
    static Long getI64(Map<?, ?> m, String k, Long dflt) { if (m == null || !m.containsKey(k)) return dflt; return asInt(m.get(k)); }
    static Map<?, ?> obj(Object v) { return v instanceof Map<?, ?> m ? m : null; }

    static Object readVal(JsonParser p) throws IOException {
        switch (p.currentToken()) {
            case VALUE_NULL: return null;
            case VALUE_TRUE: return Boolean.TRUE;
            case VALUE_FALSE: return Boolean.FALSE;
            case VALUE_STRING: return p.getText();
            case VALUE_NUMBER_INT: return switch (p.getNumberType()) { case INT, LONG -> (Object) p.getLongValue(); default -> p.getBigIntegerValue(); };
            case VALUE_NUMBER_FLOAT: return p.getDoubleValue();
            case START_OBJECT: {
                HashMap<String, Object> m = new HashMap<>();
                while (p.nextToken() == JsonToken.FIELD_NAME) { String k = p.currentName(); p.nextToken(); m.put(k, readVal(p)); }
                return m;
            }
            case START_ARRAY: {
                ArrayList<Object> l = new ArrayList<>();
                while (p.nextToken() != JsonToken.END_ARRAY) l.add(readVal(p));
                return l;
            }
            default: throw new IOException("unexpected token " + p.currentToken());
        }
    }

    static String quote(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 2).append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> { if (c < 0x20) sb.append(String.format("\\u%04x", (int) c)); else sb.append(c); }
            }
        }
        return sb.append('"').toString();
    }


    // ---------- parser swap + stage attribution (2026-12-17) ----------
    static final boolean TREE = "jackson-tree".equals(System.getenv("BENCH_JSON_PARSER"));
    static String parserName() { return TREE ? "jackson-databind-tree" : "jackson-streaming"; }
    static final ObjectMapper TREE_OM = new ObjectMapper();

    static Object nodeVal(JsonNode n) {
        if (n == null || n.isNull() || n.isMissingNode()) return null;
        if (n.isBoolean()) return n.booleanValue();
        if (n.isTextual()) return n.textValue();
        if (n.isIntegralNumber()) { return n.canConvertToLong() && !n.isBigInteger() ? (Object) n.longValue() : (Object) n.bigIntegerValue(); }
        if (n.isFloatingPointNumber()) return n.doubleValue();
        if (n.isObject()) { HashMap<String, Object> m = new HashMap<>(); var it = n.fields(); while (it.hasNext()) { var e = it.next(); m.put(e.getKey(), nodeVal(e.getValue())); } return m; }
        if (n.isArray()) { ArrayList<Object> l = new ArrayList<>(); for (JsonNode c : n) l.add(nodeVal(c)); return l; }
        return null;
    }

    /** databind/tree variant: same Ev contents as the streaming parse; payload raw text is the verbatim source slice. */
    static void parseTree(byte[] b, int off, int len, int r, Ev ev, boolean wantKeys) throws IOException {
        JsonNode root;
        try (JsonParser p = JF.createParser(b, off, len)) {
            root = TREE_OM.readTree(p);
            if (root == null || !root.isObject()) throw new IOException("not an object");
            if (p.nextToken() != null) throw new IOException("trailing content");
        }
        var it = root.fields();
        while (it.hasNext()) {
            var e = it.next(); String k = e.getKey(); JsonNode v = e.getValue();
            if (wantKeys) ev.keys.add(k);
            switch (k) {
                case "id" -> ev.id = nodeVal(v);
                case "type" -> ev.type = nodeVal(v);
                case "created_at" -> ev.createdAt = nodeVal(v);
                case "actor" -> ev.actor = nodeVal(v);
                case "repo" -> ev.repo = nodeVal(v);
                case "org" -> ev.org = nodeVal(v);
                case "public" -> ev.pub = nodeVal(v);
                case "payload" -> payloadTree(v, ev, b, off, len);
                default -> { }
            }
        }
    }

    static void payloadTree(JsonNode v, Ev ev, byte[] b, int off, int len) throws IOException {
        ev.hasPayload = true; ev.pAction = ev.pNumber = null; ev.prKeys.clear(); Arrays.fill(ev.pr, null); ev.pObj = false;
        if (v.isObject()) {
            ev.pObj = true; ev.pFalsy = v.isEmpty();
            JsonNode a = v.get("action"); if (a != null) ev.pAction = nodeVal(a);
            JsonNode n = v.get("number"); if (n != null) ev.pNumber = nodeVal(n);
            JsonNode pr = v.get("pull_request");
            if (pr != null) {
                ev.prKeys.clear(); Arrays.fill(ev.pr, null);
                if (pr.isObject()) { var it = pr.fields(); while (it.hasNext()) { var e = it.next(); ev.prKeys.add(e.getKey()); int slot = prSlot(e.getKey()); if (slot >= 0) ev.pr[slot] = nodeVal(e.getValue()); } }
            }
            ev.pRaw = rawPayloadSlice(b, off, len);
        } else if (v.isArray()) {
            ev.pFalsy = v.isEmpty();
            ev.pRaw = rawPayloadSlice(b, off, len);
        } else if (v.isTextual()) { String t = v.textValue(); ev.pRaw = quote(t); ev.pFalsy = t.isEmpty(); }
        else if (v.isNumber()) { String t = v.numberValue() instanceof java.math.BigDecimal bd ? bd.toString() : v.asText(); if (v.isBigDecimal()) t = v.decimalValue().toString(); ev.pRaw = t; ev.pFalsy = v.doubleValue() == 0.0; }
        else if (v.isBoolean()) { ev.pRaw = v.booleanValue() ? "true" : "false"; ev.pFalsy = !v.booleanValue(); }
        else { ev.pRaw = "null"; ev.pFalsy = true; }
    }

    /** verbatim source text of the top-level "payload" value (object/array), found with the streaming tokenizer for offsets only */
    static String rawPayloadSlice(byte[] b, int off, int len) throws IOException {
        try (JsonParser p = JF.createParser(b, off, len)) {
            p.nextToken();
            long x = p.currentTokenLocation().getByteOffset();
            int r = off;
            while (p.nextToken() == JsonToken.FIELD_NAME) {
                String k = p.currentName(); p.nextToken();
                if (k.equals("payload")) {
                    long s = p.currentTokenLocation().getByteOffset();
                    p.skipChildren();
                    long e = p.currentLocation().getByteOffset();
                    int i0 = r + (int) (s - x), i1 = r + (int) (e - x);
                    return new String(b, i0, i1 - i0, StandardCharsets.UTF_8);
                }
                p.skipChildren();
            }
        }
        throw new IOException("payload not found");
    }

    static final ThreadLocal<StageAcc> STAGES = ThreadLocal.withInitial(StageAcc::new);
    static double r6(double v) { return Math.round(v * 1e6) / 1e6; }
    static final class StageAcc { double read, parse, trans, write; }

    // ---------- one parsed event ----------
    static final class Ev {
        Object id, type, createdAt, actor, repo, org, pub;
        boolean hasPayload, pFalsy, pObj; String pRaw; Object pAction, pNumber;
        final ArrayList<String> prKeys = new ArrayList<>(); final Object[] pr = new Object[11];
        final ArrayList<String> keys = new ArrayList<>();
        void reset() {
            id = type = createdAt = actor = repo = org = pub = null; hasPayload = false; pFalsy = true; pObj = false; pRaw = null; pAction = pNumber = null;
            prKeys.clear(); Arrays.fill(pr, null); keys.clear();
        }
    }
    static int prSlot(String k) {
        return switch (k) { case "merged" -> 0; case "additions" -> 1; case "deletions" -> 2; case "changed_files" -> 3; case "commits" -> 4; case "comments" -> 5;
            case "review_comments" -> 6; case "created_at" -> 7; case "closed_at" -> 8; case "draft" -> 9; case "author_association" -> 10; default -> -1; };
    }

    /** parse one NDJSON line (b[off..off+len), first non-blank byte index r is '{'); throws IOException when not a single valid JSON object */
    static void parse(byte[] b, int off, int len, int r, Ev ev, boolean wantKeys) throws IOException {
        try (JsonParser p = JF.createParser(b, off, len)) {
            if (p.nextToken() != JsonToken.START_OBJECT) throw new IOException("not an object");
            long x = p.currentTokenLocation().getByteOffset();
            while (p.nextToken() == JsonToken.FIELD_NAME) {
                String k = p.currentName(); p.nextToken();
                if (wantKeys) ev.keys.add(k);
                switch (k) {
                    case "id" -> ev.id = readVal(p);
                    case "type" -> ev.type = readVal(p);
                    case "created_at" -> ev.createdAt = readVal(p);
                    case "actor" -> ev.actor = readVal(p);
                    case "repo" -> ev.repo = readVal(p);
                    case "org" -> ev.org = readVal(p);
                    case "public" -> ev.pub = readVal(p);
                    case "payload" -> readPayload(p, ev, b, r, x);
                    default -> p.skipChildren();
                }
            }
            if (p.nextToken() != null) throw new IOException("trailing content");
        }
    }

    static void readPayload(JsonParser p, Ev ev, byte[] b, int r, long x) throws IOException {
        long s = p.currentTokenLocation().getByteOffset();
        ev.hasPayload = true; ev.pAction = ev.pNumber = null; ev.prKeys.clear(); Arrays.fill(ev.pr, null); ev.pObj = false;
        switch (p.currentToken()) {
            case START_OBJECT -> {
                boolean any = false;
                while (p.nextToken() == JsonToken.FIELD_NAME) {
                    any = true; String k = p.currentName(); p.nextToken();
                    switch (k) {
                        case "action" -> ev.pAction = readVal(p);
                        case "number" -> ev.pNumber = readVal(p);
                        case "pull_request" -> readPr(p, ev);
                        default -> p.skipChildren();
                    }
                }
                long e = p.currentLocation().getByteOffset();
                int i0 = r + (int) (s - x), i1 = r + (int) (e - x);
                ev.pRaw = new String(b, i0, i1 - i0, StandardCharsets.UTF_8); ev.pFalsy = !any; ev.pObj = true;
            }
            case START_ARRAY -> {
                boolean any = false;
                while (p.nextToken() != JsonToken.END_ARRAY) { any = true; p.skipChildren(); }
                long e = p.currentLocation().getByteOffset();
                int i0 = r + (int) (s - x), i1 = r + (int) (e - x);
                ev.pRaw = new String(b, i0, i1 - i0, StandardCharsets.UTF_8); ev.pFalsy = !any;
            }
            case VALUE_STRING -> { String t = p.getText(); ev.pRaw = quote(t); ev.pFalsy = t.isEmpty(); }
            case VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT -> { String t = p.getText(); ev.pRaw = t; ev.pFalsy = Double.parseDouble(t) == 0.0; }
            case VALUE_TRUE -> { ev.pRaw = "true"; ev.pFalsy = false; }
            case VALUE_FALSE -> { ev.pRaw = "false"; ev.pFalsy = true; }
            default -> { ev.pRaw = "null"; ev.pFalsy = true; }
        }
    }

    static void readPr(JsonParser p, Ev ev) throws IOException {
        ev.prKeys.clear(); Arrays.fill(ev.pr, null);
        if (p.currentToken() != JsonToken.START_OBJECT) { p.skipChildren(); return; }
        while (p.nextToken() == JsonToken.FIELD_NAME) {
            String k = p.currentName(); p.nextToken(); ev.prKeys.add(k);
            int slot = prSlot(k);
            if (slot >= 0) ev.pr[slot] = readVal(p); else p.skipChildren();
        }
    }

    /** line splitting over a stream with a growable buffer; the returned slice is valid until the next call */
    static final class Lines implements Closeable {
        @Override public void close() throws IOException { in.close(); }
        final InputStream in; byte[] buf = new byte[1 << 20]; int pos, lim; boolean eof; int s, e;
        Lines(InputStream in) { this.in = in; }
        boolean next() throws IOException {
            while (true) {
                for (int i = pos; i < lim; i++) {
                    if (buf[i] == '\n') { s = pos; e = i; pos = i + 1; return true; }
                }
                if (eof) { if (pos < lim) { s = pos; e = lim; pos = lim; return true; } return false; }
                if (pos > 0) { System.arraycopy(buf, pos, buf, 0, lim - pos); lim -= pos; pos = 0; }
                if (lim == buf.length) buf = Arrays.copyOf(buf, buf.length * 2);
                int n = in.read(buf, lim, buf.length - lim);
                if (n < 0) eof = true; else lim += n;
            }
        }
    }

    static String sha256(Path p) throws IOException {
        try (InputStream in = Files.newInputStream(p)) {
            MessageDigest md = MessageDigest.getInstance("SHA-256"); byte[] buf = new byte[1 << 20]; int n;
            while ((n = in.read(buf)) > 0) md.update(buf, 0, n);
            return HexFormat.of().formatHex(md.digest());
        } catch (java.security.NoSuchAlgorithmException e) { throw new IOException(e); }
    }

    static long[] parseName(Path p) {   // {epoch day, hour}
        Matcher m = NAME.matcher(p.getFileName().toString());
        if (!m.matches()) return null;
        int h = Integer.parseInt(m.group(2));
        if (h > 23) return null;
        try { return new long[]{LocalDate.parse(m.group(1)).toEpochDay(), h}; } catch (Exception e) { return null; }
    }

    record HourResult(Map<String, Object> rep, long startUs) {}

    static void inc(Map<String, Long> m, String k) { m.merge(k, 1L, Long::sum); }

    static HourResult processHour(Path path, Path lake) throws IOException {
        long t0 = System.nanoTime();
        long[] nm = parseName(path);
        if (nm == null) throw new IOException("bad file name " + path);
        String fn = path.getFileName().toString();
        Matcher mm = NAME.matcher(fn); mm.matches();
        String key = "dt=" + mm.group(1) + "/hour=" + String.format("%02d", (int) nm[1]);
        long lo = (nm[0] * 86400L + nm[1] * 3600L) * 1_000_000L, hi = lo + HOUR_US;
        Path qpath = lake.resolve("quarantine").resolve(key).resolve("rejects.jsonl");
        Files.createDirectories(qpath.getParent());
        Path qtmp = qpath.resolveSibling("rejects.jsonl.tmp");
        long linesIn = 0, rowsOk = 0, dup = 0, emptyAr = 0, orgNull = 0, prEvents = 0, prClosed = 0, prMissing = 0;
        TreeMap<String, Long> quarantined = new TreeMap<>(), typeCounts = new TreeMap<>();
        TreeSet<String> topKeys = new TreeSet<>(), prKeys = new TreeSet<>();
        LongSet seen = new LongSet();
        Ev ev = new Ev();
        StageAcc ST = new StageAcc();
        try (Sink bronze = new Sink(lake.resolve("bronze/events").resolve(key).resolve("part.parquet"), BRONZE);
             Sink silver = new Sink(lake.resolve("silver/events").resolve(key).resolve("part.parquet"), SILVER);
             Sink prs = new Sink(lake.resolve("silver/pull_requests").resolve(key).resolve("part.parquet"), PR);
             OutputStream qraw = new FileOutputStream(qtmp.toFile());
             BufferedOutputStream qf = new BufferedOutputStream(qraw, 1 << 16);
             Lines rd = new Lines(new GZIPInputStream(new FileInputStream(path.toFile()), 1 << 16))) {
            long clk = System.nanoTime();
            boolean done = false;
            while (!done) {
                ArrayList<byte[]> chunk = new ArrayList<>();
                int csize = 0;
                while (csize < (1 << 20)) {
                    if (!rd.next()) { done = true; break; }
                    chunk.add(Arrays.copyOfRange(rd.buf, rd.s, rd.e));
                    csize += rd.e - rd.s + 1;
                }
                long now = System.nanoTime(); ST.read += (now - clk) / 1e9; clk = now;
                ArrayList<Object[]> parsed = new ArrayList<>(chunk.size());
                for (byte[] ln_ : chunk) {
                    int s = 0, e = ln_.length;
                    if (e == s) continue;
                    linesIn++;
                    byte[] b = ln_;
                    int r = s;
                    while (r < e && (b[r] == ' ' || b[r] == '\t' || b[r] == '\r' || b[r] == '\n')) r++;
                    if (r >= e) { parsed.add(new Object[]{ln_, linesIn, null, "blank"}); continue; }
                    Ev pev = new Ev();
                    boolean ok = b[r] == '{' && validUtf8(b, s, e);
                    if (ok) { try { if (TREE) parseTree(b, s, e - s, r, pev, linesIn <= TOPKEY_SAMPLE); else parse(b, s, e - s, r, pev, linesIn <= TOPKEY_SAMPLE); } catch (IOException ex) { ok = false; } }
                    parsed.add(new Object[]{ln_, linesIn, ok ? pev : null, ok ? "ok" : "bad"});
                }
                now = System.nanoTime(); ST.parse += (now - clk) / 1e9; clk = now;
                for (Object[] it : parsed) {
                    byte[] ln_ = (byte[]) it[0];
                    long lnNo = (Long) it[1];
                    int s = 0, e = ln_.length;
                    byte[] b = ln_;
                    if (it[2] == null) { quarantine(qf, quarantined, "malformed_json", lnNo, b, s, e, null); continue; }
                    ev = (Ev) it[2];
                if (lnNo <= TOPKEY_SAMPLE) topKeys.addAll(ev.keys);
                Long eid = idOf(ev.id);
                String etype = ev.type instanceof String t && !t.isEmpty() ? t : null;
                if (eid == null || etype == null || !truthy(ev.createdAt)) { quarantine(qf, quarantined, "missing_required", lnNo, b, s, e, qid(ev.id)); continue; }
                long ts = ev.createdAt instanceof String cs ? toUs(cs) : NULL_TS;
                if (ts == NULL_TS) { quarantine(qf, quarantined, "bad_timestamp", lnNo, b, s, e, qid(ev.id)); continue; }
                if (ts < lo || ts >= hi) { quarantine(qf, quarantined, "out_of_window", lnNo, b, s, e, qid(ev.id)); continue; }
                if (!seen.add(eid)) { dup++; continue; }
                rowsOk++; inc(typeCounts, etype);
                Map<?, ?> actor = obj(ev.actor), repo = obj(ev.repo), org = obj(ev.org);
                String alogin = getStr(actor, "login", ""), rname = getStr(repo, "name", "");
                if (actor == null || !truthy(actor.get("login")) || repo == null || !truthy(repo.get("name"))) emptyAr++;
                String orgLogin = org != null ? getStr(org, "login", "") : null;
                if (orgLogin == null) orgNull++;
                boolean pub = truthy(ev.pub);
                String praw = ev.hasPayload && !ev.pFalsy ? ev.pRaw : "{}";
                Pq.Row br = bronze.row;
                br.i64(0, eid); br.str(1, etype); br.i64(2, ts); br.i64(3, getI64(actor, "id", 0L)); br.str(4, alogin);
                br.i64(5, getI64(repo, "id", 0L)); br.str(6, rname); br.str(7, orgLogin); br.bool(8, pub); br.str(9, praw);
                bronze.end();
                String action = !etype.equals("PushEvent") && ev.pObj ? asStr(ev.pAction) : null;
                if (etype.equals("PullRequestEvent")) {
                    prEvents++;
                    prKeys.addAll(ev.prKeys);
                    Object[] p = ev.pr;
                    Boolean merged = asBool(p[0]); Long add = asInt(p[1]);
                    Pq.Row pr = prs.row;
                    pr.i64(0, eid); pr.i64(1, ts); pr.str(2, rname); pr.str(3, action); pr.i64(4, ev.pObj ? asInt(ev.pNumber) : null); pr.bool(5, merged); pr.i64(6, add);
                    pr.i64(7, asInt(p[2])); pr.i64(8, asInt(p[3])); pr.i64(9, asInt(p[4])); pr.i64(10, asInt(p[5])); pr.i64(11, asInt(p[6]));
                    String c1 = asStr(p[7]), c2 = asStr(p[8]);
                    long u1 = c1 == null ? NULL_TS : toUs(c1), u2 = c2 == null ? NULL_TS : toUs(c2);
                    if (u1 != NULL_TS) pr.i64(12, u1);
                    if (u2 != NULL_TS) pr.i64(13, u2);
                    pr.bool(14, asBool(p[9])); pr.str(15, asStr(p[10]));
                    prs.end();
                    if ("closed".equals(action)) { prClosed++; if (merged == null || add == null) prMissing++; }
                }
                Pq.Row sr = silver.row;
                sr.i64(0, eid); sr.str(1, etype); sr.i64(2, ts); sr.str(3, alogin); sr.str(4, rname); sr.str(5, orgLogin); sr.str(6, action);
                silver.end();
                }
                now = System.nanoTime(); ST.trans += (now - clk) / 1e9; clk = now;
            }
            long tw = System.nanoTime();
            bronze.close(); silver.close(); prs.close();
            ST.write += (System.nanoTime() - tw) / 1e9;
            STAGES.set(ST);
            qf.flush(); qraw.flush(); ((FileOutputStream) qraw).getFD().sync();
        }
        Files.move(qtmp, qpath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        LinkedHashMap<String, Object> rep = new LinkedHashMap<>();
        rep.put("file", fn); rep.put("key", key); rep.put("sha256", sha256(path)); rep.put("bytes", Files.size(path));
        rep.put("lines_in", linesIn); rep.put("rows_ok", rowsOk); rep.put("dup_in_file", dup); rep.put("quarantined", quarantined);
        rep.put("empty_actor_or_repo", emptyAr); rep.put("org_null", orgNull); rep.put("pr_events", prEvents); rep.put("pr_closed", prClosed);
        rep.put("pr_closed_missing_features", prMissing); rep.put("type_counts", typeCounts);
        rep.put("top_level_keys_sampled", new ArrayList<>(topKeys)); rep.put("pull_request_keys", new ArrayList<>(prKeys));
        rep.put("seconds", (System.nanoTime() - t0) / 1e9);
        rep.put("_stages", STAGES.get());
        return new HourResult(rep, lo);
    }

    /** id: str -> int(str), bool -> 0/1, int64, float (finite, |x| < 9.2e18) truncated; anything else -> null */
    static Long idOf(Object v) {
        if (v instanceof String s) { try { return Long.parseLong(s.strip()); } catch (NumberFormatException e) { return null; } }
        if (v instanceof Boolean b) return b ? 1L : 0L;
        if (v instanceof Long l) return l;
        if (v instanceof Double d && Double.isFinite(d) && Math.abs(d) < 9.2e18) return (long) (double) d;
        return null;
    }
    static String qid(Object v) {
        if (v instanceof String s) return s;
        if (v instanceof Long || v instanceof BigInteger) return v.toString();
        if (v instanceof Boolean b) return b ? "True" : "False";
        return null;
    }

    static void quarantine(OutputStream qf, Map<String, Long> q, String reason, long ln, byte[] b, int s, int e, String id) throws IOException {
        inc(q, reason);
        String raw = new String(b, s, e - s, StandardCharsets.UTF_8);
        String line = "{\"reason\": " + quote(reason) + ", \"id\": " + (id == null ? "null" : quote(id)) + ", \"line_no\": " + ln + ", \"raw\": " + quote(raw) + "}\n";
        qf.write(line.getBytes(StandardCharsets.UTF_8));
    }

    // ---------- state / commit ----------
    static void writeJsonAtomic(Path p, Object v) throws IOException {
        Files.createDirectories(p.getParent());
        Path tmp = p.resolveSibling(p.getFileName() + ".tmp");
        OM.writeValue(tmp.toFile(), v);
        Files.move(tmp, p, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }
    @SuppressWarnings("unchecked") static TreeSet<String> strSet(Object o) { return o == null ? new TreeSet<>() : new TreeSet<>((List<String>) o); }

    @SuppressWarnings("unchecked")
    static List<String> commit(List<HourResult> reps, Map<String, Object> st, Path lake) throws IOException {
        List<String> failed = new ArrayList<>();
        for (HourResult hr : reps) {
            Map<String, Object> rep = hr.rep;
            TreeSet<String> cur = strSet(rep.get("pull_request_keys"));
            if (strSet(st.get("pr_schema_baseline")).isEmpty() && !cur.isEmpty()) st.put("pr_schema_baseline", new ArrayList<>(cur));
            TreeSet<String> base = strSet(st.get("pr_schema_baseline"));
            TreeSet<String> added = new TreeSet<>(cur); added.removeAll(base);
            TreeSet<String> removed = new TreeSet<>(base); removed.removeAll(cur);
            rep.put("pr_keys_added_vs_baseline", new ArrayList<>(added)); rep.put("pr_keys_removed_vs_baseline", new ArrayList<>(removed));
            long q = ((Map<String, Long>) rep.get("quarantined")).values().stream().mapToLong(Long::longValue).sum();
            double linesIn = (Long) rep.get("lines_in"), rowsOk = (Long) rep.get("rows_ok"), prClosed = (Long) rep.get("pr_closed");
            LinkedHashMap<String, Object> checks = new LinkedHashMap<>();
            checks.put("quarantine_rate_le_1pct", q <= 0.01 * linesIn);
            checks.put("empty_actor_repo_le_0.1pct", (Long) rep.get("empty_actor_or_repo") <= 0.001 * rowsOk);
            checks.put("closed_pr_features_present_ge_95pct", prClosed == 0 || (Long) rep.get("pr_closed_missing_features") <= 0.05 * prClosed);
            checks.put("pr_schema_no_removed_keys", removed.isEmpty());
            boolean prOk = (Boolean) checks.get("closed_pr_features_present_ge_95pct");
            rep.put("checks", checks); rep.put("pr_ok", prOk);
            String key = (String) rep.get("key");
            if (!prOk) failed.add(key);
            writeJsonAtomic(lake.resolve("_dq").resolve(key).resolve("dq.json"), rep);
            LinkedHashMap<String, Object> ent = new LinkedHashMap<>();
            ent.put("sha256", rep.get("sha256")); ent.put("key", key); ent.put("rows_ok", rep.get("rows_ok")); ent.put("pr_ok", prOk);
            ent.put("loaded_at", DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC).format(Instant.now()));
            ((Map<String, Object>) st.get("loaded")).put((String) rep.get("file"), ent);
            String end = fmtUs(hr.startUs + HOUR_US);
            if (end.compareTo((String) st.get("watermark")) > 0) st.put("watermark", end);
            writeJsonAtomic(lake.resolve("_state.json"), st);
        }
        return failed;
    }

    static void fsync(Path p) {
        try (FileChannel c = FileChannel.open(p, StandardOpenOption.READ)) { c.force(true); } catch (IOException e) { /* directories on some FS */ }
    }
    static void fsyncTree(Path root, long sinceMs) throws IOException {
        try (var st = Files.walk(root)) {
            for (Path p : (Iterable<Path>) st::iterator) {
                if (Files.isDirectory(p)) fsync(p);
                else if (Files.getLastModifiedTime(p).toMillis() >= sinceMs) fsync(p);
            }
        }
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> run(Path raw, Path lake, int workers, boolean force) throws Exception {
        long t0 = System.nanoTime();
        long since = System.currentTimeMillis() - 1000;
        Files.createDirectories(lake);
        Map<String, Object> st;
        Path sp = lake.resolve("_state.json");
        if (Files.exists(sp)) st = OM.readValue(sp.toFile(), LinkedHashMap.class);
        else { st = new LinkedHashMap<>(); st.put("watermark", ""); st.put("loaded", new LinkedHashMap<>()); st.put("pr_schema_baseline", new ArrayList<>()); }
        List<Path> files = new ArrayList<>();
        try (var ds = Files.newDirectoryStream(raw, "*.json.gz")) { for (Path p : ds) files.add(p); }
        Collections.sort(files);
        List<Path> todo = new ArrayList<>(); int skipped = 0;
        Map<String, Object> loaded = (Map<String, Object>) st.get("loaded");
        for (Path f : files) {
            if (parseName(f) == null) throw new IOException("bad input name " + f);
            Map<String, Object> ent = (Map<String, Object>) loaded.get(f.getFileName().toString());
            if (ent != null && !force && sha256(f).equals(ent.get("sha256"))) { skipped++; continue; }
            todo.add(f);
        }
        todo.sort(Comparator.comparingLong((Path p) -> parseName(p)[0] * 24 + parseName(p)[1]));
        ExecutorService ex = Executors.newFixedThreadPool(Math.max(1, Math.min(workers, Math.max(1, todo.size()))));
        List<Future<HourResult>> fs = new ArrayList<>();
        for (Path p : todo) fs.add(ex.submit(() -> processHour(p, lake)));
        List<HourResult> reps = new ArrayList<>();
        try { for (Future<HourResult> f : fs) reps.add(f.get()); }
        catch (ExecutionException e) { ex.shutdownNow(); throw e.getCause() instanceof Exception c ? c : e; }
        ex.shutdown();
        double t1 = (System.nanoTime() - t0) / 1e9;
        long rowsOk = 0, quarantined = 0;
        for (HourResult h : reps) { rowsOk += (Long) h.rep.get("rows_ok"); quarantined += ((Map<String, Long>) h.rep.get("quarantined")).values().stream().mapToLong(Long::longValue).sum(); }
        ArrayList<StageAcc> sts = new ArrayList<>();
        for (HourResult h : reps) sts.add((StageAcc) h.rep.remove("_stages"));
        List<String> failed = reps.isEmpty() ? List.of() : commit(reps, st, lake);
        Map<String, Object> gold = reps.isEmpty() ? Map.of() : Gold.build(lake, workers);
        fsyncTree(lake, since);
        LinkedHashMap<String, Object> out = new LinkedHashMap<>();
        out.put("stage", "etl"); out.put("ok", true); out.put("lang", "java"); out.put("workers", workers);
        out.put("files_seen", todo.size() + skipped); out.put("files_loaded", todo.size()); out.put("files_skipped", skipped);
        out.put("rows_ok", rowsOk); out.put("quarantined", quarantined); out.put("dq_failed_hours", failed); out.put("gold", gold);
        out.put("hours_s", t1); out.put("total_s", (System.nanoTime() - t0) / 1e9);
        double[] ss = new double[4];
        for (StageAcc a : sts) { if (a != null) { ss[0] += a.read; ss[1] += a.parse; ss[2] += a.trans; ss[3] += a.write; } }
        LinkedHashMap<String, Object> stm = new LinkedHashMap<>();
        stm.put("read_gunzip_s", r6(ss[0])); stm.put("parse_s", r6(ss[1])); stm.put("transform_validate_s", r6(ss[2])); stm.put("write_parquet_s", r6(ss[3]));
        stm.put("gold_s", r6((System.nanoTime() - t0) / 1e9 - t1)); stm.put("hours_wall_s", r6(t1));
        stm.put("note", "read/parse/transform are sums over hour workers (overlap in wall time); Java writes each row through ParquetWriter, so row encoding/compression is inside transform_validate_s and write_parquet_s is only sink close (row-group flush, footer, fsync); gold_s includes commit, gold and fsync");
        out.put("json_parser", parserName()); out.put("stage_times", stm);
        return out;
    }
}

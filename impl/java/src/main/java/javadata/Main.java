package javadata;

import java.nio.file.Path;
import java.util.*;

public final class Main {
    static String flag(String[] a, String n) { for (int i = 0; i < a.length - 1; i++) if (a[i].equals(n)) return a[i + 1]; return null; }
    static String need(String[] a, String n) { String v = flag(a, n); if (v == null) { System.err.println("missing " + n); System.exit(2); } return v; }

    /** real resolved versions: jar names on the class path (java.class.path lists the expanded lib/* wildcard) */
    static Map<String, Object> libs() {
        TreeMap<String, Object> m = new TreeMap<>();
        java.util.regex.Pattern p = java.util.regex.Pattern.compile("^(.*?)-(\\d[\\w.\\-]*)\\.jar$");
        Set<String> want = Set.of("jackson-core", "jackson-databind", "parquet-hadoop", "parquet-column", "hadoop-client-api", "hadoop-client-runtime", "zstd-jni", "iceberg-core", "iceberg-parquet",
            "iceberg-data", "sqlite-jdbc", "slf4j-nop");
        for (String e : System.getProperty("java.class.path").split(java.io.File.pathSeparator)) {
            var mt = p.matcher(Path.of(e).getFileName().toString());
            if (mt.matches() && want.contains(mt.group(1))) m.put(mt.group(1), mt.group(2));
        }
        return m;
    }

    public static void main(String[] args) throws Exception {
        String cmd = args.length > 0 ? args[0] : "";
        int workers = 1; try { workers = Integer.parseInt(flag(args, "--workers")); } catch (Exception e) { /* default 1 */ }
        Object res;
        try {
            switch (cmd) {
                case "version" -> {
                    LinkedHashMap<String, Object> o = new LinkedHashMap<>();
                    o.put("lang", "java"); o.put("runtime", System.getProperty("java.vendor.version", System.getProperty("java.version")) + " (" + System.getProperty("java.vm.name") + ")"); o.put("libs", libs());
                    res = o;
                }
                case "etl" -> res = Etl.run(Path.of(need(args, "--raw")), Path.of(need(args, "--lake")), workers, Arrays.asList(args).contains("--force"));
                case "ds" -> res = Ds.run(Path.of(need(args, "--lake")), Path.of(need(args, "--out")), Path.of(need(args, "--init")));
                case "iceberg" -> res = Ice.run(Path.of(need(args, "--lake")), Path.of(need(args, "--out")).toAbsolutePath());
                default -> { System.err.println("usage: javadata version | etl --raw D --lake D [--workers N] [--force] | ds --lake D --out D --init F | iceberg --lake D --out D"); System.exit(2); return; }
            }
        } catch (Throwable t) {
            System.err.println("error: " + t);
            if (System.getenv("JAVADATA_TRACE") != null) t.printStackTrace();
            System.exit(1); return;
        }
        System.out.println(new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(res));
        System.exit(0);
    }
}

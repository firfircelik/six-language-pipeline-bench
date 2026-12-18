// Stage attribution + parser switch (2026-12-17). Clock read only at chunk (~1 MiB decompressed) boundaries and row-group flushes.
using System.Diagnostics;
using System.Text;
using System.Text.Json;

static class StageTime
{
    [ThreadStatic] public static double WriteS;
    public static readonly bool Doc = Environment.GetEnvironmentVariable("BENCH_JSON_PARSER") == "jsondocument";
    public static string ParserName => Doc ? "System.Text.Json JsonDocument" : "System.Text.Json Utf8JsonReader";
    public static double Now() => (double)Stopwatch.GetTimestamp() / Stopwatch.Frequency;
}

sealed class StageAcc { public double Read, Parse, Trans, Write; }

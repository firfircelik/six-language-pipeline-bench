using System.Reflection;
using System.Runtime;
using System.Runtime.InteropServices;
using System.Text.Json;

namespace DotData;

public static class Program
{
    static string Flag(string[] a, string n) { for (int i = 0; i < a.Length - 1; i++) if (a[i] == n) return a[i + 1]; return null; }
    static string Need(string[] a, string n) { var v = Flag(a, n); if (v == null) { Console.Error.WriteLine("missing " + n); Environment.Exit(2); } return v; }
    static string Ver(Assembly a) { var v = a.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? a.GetName().Version?.ToString(); int p = v.IndexOf('+'); return p > 0 ? v[..p] : v; }

    public static int Main(string[] args)
    {
        string cmd = args.Length > 0 ? args[0] : "";
        int workers = 1; int.TryParse(Flag(args, "--workers"), out workers); if (workers < 1) workers = 1;
        object res;
        try
        {
            switch (cmd)
            {
                case "version":
                    res = new Dictionary<string, object>
                    {
                        ["lang"] = "dotnet", ["runtime"] = RuntimeInformation.FrameworkDescription + " (" + RuntimeInformation.RuntimeIdentifier + ", " + (GCSettings.IsServerGC ? "ServerGC" : "WorkstationGC") + ", JIT + TieredPGO)",
                        ["libs"] = new SortedDictionary<string, string> { ["ParquetSharp"] = Ver(typeof(ParquetSharp.ParquetFileReader).Assembly), ["System.Text.Json"] = Ver(typeof(JsonSerializer).Assembly) }
                    };
                    break;
                case "etl": res = Etl.Run(Need(args, "--raw"), Need(args, "--lake"), workers, args.Contains("--force")); break;
                case "ds": res = Ds.Run(Need(args, "--lake"), Need(args, "--out"), Need(args, "--init")); break;
                case "iceberg": res = Iceberg.Run(Need(args, "--lake"), Need(args, "--out")); break;
                default: Console.Error.WriteLine("usage: dotdata version | etl --raw D --lake D [--workers N] [--force] | ds --lake D --out D --init F | iceberg --lake D --out D [--workers N]"); return 2;
            }
        }
        catch (Exception t)
        {
            Console.Error.WriteLine("error: " + t.GetType().Name + ": " + t.Message);
            if (Environment.GetEnvironmentVariable("DOTDATA_TRACE") != null) Console.Error.WriteLine(t);
            return 1;
        }
        Console.Out.WriteLine(JsonSerializer.Serialize(res));
        return 0;
    }
}

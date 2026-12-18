// Read-only probe: what does .NET FileInfo.Length report for a symlink vs its target?
using System; using System.IO;
foreach (var p in args) {
    var fi = new FileInfo(p);
    Console.WriteLine($"{p}\tFileInfo.Length={fi.Length}\tLinkTarget={(fi.LinkTarget ?? "(none)")}\tstat_followed={new FileInfo(fi.ResolveLinkTarget(true)?.FullName ?? p).Length}");
}

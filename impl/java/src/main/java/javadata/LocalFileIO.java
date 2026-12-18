package javadata;

import org.apache.iceberg.Files;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;

import java.io.File;
import java.util.Map;

/** Local filesystem FileIO (no Hadoop FileSystem): accepts plain paths and file: URIs. */
public class LocalFileIO implements FileIO {
    private Map<String, String> props = Map.of();
    static File f(String p) { if (p.startsWith("file://")) p = p.substring(7); else if (p.startsWith("file:")) p = p.substring(5); return new File(p); }
    @Override public InputFile newInputFile(String path) { return Files.localInput(f(path)); }
    @Override public OutputFile newOutputFile(String path) { return Files.localOutput(f(path)); }
    @Override public void deleteFile(String path) { f(path).delete(); }
    @Override public Map<String, String> properties() { return props; }
    @Override public void initialize(Map<String, String> p) { props = p; }
    @Override public void close() {}
}

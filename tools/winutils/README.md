# Windows Hadoop shim (winutils)

Spark's local file source uses Hadoop `NativeIO` while listing files. On Windows,
Hadoop calls a native `access0` function that is absent unless `hadoop.dll` and
`winutils.exe` are available. Without them, Structured Streaming fails with:

```text
java.lang.UnsatisfiedLinkError: org.apache.hadoop.io.nativeio.NativeIO$Windows.access0
```

This folder supplies the two binaries from the widely used
[cdarlint/winutils](https://github.com/cdarlint/winutils) project, built for
Apache Hadoop 3.3.6:

| File | Size | Purpose |
|---|---:|---|
| `hadoop-3.3.6/bin/winutils.exe` | 119,296 B | Windows file-system helper |
| `hadoop-3.3.6/bin/hadoop.dll` | 78,848 B | Hadoop native I/O library |

`src/streaming_news_pipeline.py` sets `HADOOP_HOME` and prepends this `bin`
folder to `PATH` **only when `os.name == "nt"`**. Linux and GitHub Actions do
not use these files.

Apache Hadoop is licensed under the Apache License 2.0. The binaries are
redistributed unchanged for local development convenience; see
<https://github.com/cdarlint/winutils> for the upstream build and checksums.

/*
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 */
package ai.beestream.maint;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Type;

/** {@code jitmaint}: GPU table maintenance for Apache Iceberg. Run {@code jitmaint help} for the commands. */
public final class JitMaint {
  static final String VERSION = "0.1.0";

  static final String USAGE =
      """
      jitmaint %s: GPU table maintenance for Apache Iceberg

      Commands (each works on one table: --table-path PATH, or --catalog hadoop|glue|rest ... --table db.t):
        qualify       is a GPU usable here, and does the engine support this table?
        estimate      from the table's metadata: what compaction costs on a GPU vs Spark on a CPU instance
        compact       rewrite the data files with every delete applied (one commit)   [--sorted] [--verify]
        convert       equality deletes -> deletion vectors, no data rewritten (GPU, or the CPU twin)
        delete-keys   delete the rows whose --column holds a key in --keys FILE, as deletion vectors
        erase         GDPR erasure: delete-keys, compact, expire and delete the replaced files, then
                      verify no erased row is read or stored and those files are gone
                          --column C --keys FILE [--expire-all]
        stats         distinct-value sketches (Puffin) of --columns a,b
        quickstart    write a 16M-row demo warehouse with deletes and run convert, compact and erase on it
        help | version

      Options: --dry-run (plan only)  --json FILE (write the result)  --catalog.<key> VALUE (catalog property)
               --catalog-file FILE (catalog properties)  --gpu-price / --cpu-price (USD/h for estimate)
      Secrets: JITMAINT_CATALOG_TOKEN, JITMAINT_S3_ACCESS_KEY_ID, JITMAINT_S3_SECRET_ACCESS_KEY

      Examples:
        jitmaint qualify  --table-path /data/wh/db/events
        jitmaint estimate --catalog glue --warehouse s3://bucket/wh --table db.events
        jitmaint compact  --catalog rest --uri https://catalog.example.com --table db.events --verify
        jitmaint erase    --table-path /data/wh/db/customers --column customer_id --keys erase.txt
      """;

  private JitMaint() {}

  public static void main(String[] argv) {
    System.exit(run(argv));
  }

  static int run(String... argv) {
    Args args = Args.parse(argv);
    try {
      switch (args.command) {
        case "help", "-h", "--help" -> System.out.printf(USAGE, VERSION);
        case "version", "--version" -> System.out.println("jitmaint " + VERSION);
        case "qualify" -> qualify(args);
        case "estimate" -> estimate(args);
        case "compact" -> compact(args);
        case "convert" -> convert(args);
        case "delete-keys" -> deleteKeys(args);
        case "erase" -> erase(args);
        case "stats" -> stats(args);
        case "quickstart" -> quickstart(args);
        default -> throw new Args.UsageException("unknown command '" + args.command + "'");
      }
      return 0;
    } catch (Args.UsageException e) {
      System.err.println("jitmaint: " + e.getMessage() + "\n");
      System.err.printf(USAGE, VERSION);
      return 2;
    } catch (RuntimeException e) {
      System.err.println("jitmaint: " + args.command + " failed: " + e.getMessage());
      if (System.getenv("JITMAINT_DEBUG") != null) {
        e.printStackTrace();
      }
      return 1;
    }
  }

  private static void qualify(Args args) {
    Engine engine = Engine.load();
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("engine", engine == null ? "CPU-only build (no GPU module): estimate and verify only" : engine.device());
    if (args.has("table-path") || args.has("catalog")) {
      TableProfile p = TableProfile.of(Tables.load(args));
      out.put("table", p.name());
      out.put("format_version", p.formatVersion());
      out.put("data_files", p.dataFiles());
      out.put("delete_files", p.deleteFiles());
      out.put("sorted", p.sorted());
      out.put("gpu_rewrite", p.unsupported().isEmpty() ? "supported" : "not supported: " + String.join("; ", p.unsupported()));
      out.put("gpu_convert", p.equalityDeleteFiles() > 0 ? "has equality deletes to convert" : "nothing to convert");
    }
    report(args, out);
  }

  private static void estimate(Args args) {
    TableProfile p = TableProfile.of(Tables.load(args));
    Estimate.Rates m = Estimate.MEASURED;
    Estimate.Rates rates =
        new Estimate.Rates(
            m.gpuSortedGbPerSec(),
            m.binPackOverCpuMin(),
            m.binPackOverCpuMax(),
            m.sortedOverCpuMin(),
            m.sortedOverCpuMax(),
            m.gpuConvertRowsPerSec(),
            m.cpuTwinConvertRowsPerSec(),
            args.number("gpu-price", m.gpuPricePerHour()),
            args.number("cpu-price", m.cpuPricePerHour()),
            m.gpuInstance(),
            m.cpuInstance());
    Map<String, Object> out = new LinkedHashMap<>(Estimate.of(p, rates, args.flag("sorted") || p.sorted()));
    report(args, out);
  }

  private static void compact(Args args) {
    Table table = Tables.load(args);
    TableProfile p = TableProfile.of(table);
    boolean sorted = args.flag("sorted") || p.sorted();
    if (!p.unsupported().isEmpty()) {
      throw new IllegalStateException(
          "the GPU rewrite does not support " + p.name() + ": " + String.join("; ", p.unsupported())
              + " (Spark's CALL system.rewrite_data_files does)");
    }
    if (args.flag("dry-run")) {
      report(args, new LinkedHashMap<>(Estimate.of(p, Estimate.MEASURED, sorted)));
      return;
    }
    Verify.Fingerprint before = args.flag("verify") ? Verify.fingerprint(table) : null;
    Map<String, Object> out = engine().compact(table, sorted);
    if (before != null) {
      Verify.Fingerprint after = Verify.fingerprint(table);
      out.put("verified", before.equals(after) ? "yes (rows and checksum unchanged)" : "NO: " + before + " -> " + after);
      if (!before.equals(after)) {
        report(args, out);
        throw new IllegalStateException("the compacted table does not answer as before");
      }
    }
    report(args, out);
  }

  private static void convert(Args args) {
    Table table = Tables.load(args);
    if (args.flag("dry-run")) {
      report(args, new LinkedHashMap<>(Estimate.of(TableProfile.of(table), Estimate.MEASURED, false)));
      return;
    }
    Verify.Fingerprint before = args.flag("verify") ? Verify.fingerprint(table) : null;
    Map<String, Object> out = engine().convert(table);
    if (before != null) {
      Verify.Fingerprint after = Verify.fingerprint(table);
      out.put("verified", before.equals(after) ? "yes (rows and checksum unchanged)" : "NO: " + before + " -> " + after);
    }
    report(args, out);
  }

  private static void deleteKeys(Args args) {
    Table table = Tables.load(args);
    String column = args.require("column");
    List<Object> keys = keys(table, column, args.require("keys"));
    report(args, engine().deleteKeys(table, column, keys));
  }

  /**
   * GDPR erasure ("right to be forgotten"): the rows of the given keys are deleted (deletion vectors), the
   * files holding them rewritten without them, older snapshots expired, and every file they alone referenced
   * deleted from storage. Then the table and every live file are read back on the CPU, and the replaced files
   * checked to be gone. A file that a branch, a tag or a retained snapshot still references is kept, and the
   * erasure reported as incomplete.
   */
  private static void erase(Args args) {
    Table table = Tables.load(args);
    String column = args.require("column");
    List<Object> keys = keys(table, column, args.require("keys"));
    if (args.flag("dry-run")) {
      Map<String, Object> out = new LinkedHashMap<>();
      out.put("keys", keys.size());
      Verify.Erasure now = Verify.erasure(table, column, new HashSet<>(keys));
      out.put("rows_to_erase", now.rowsRead());
      report(args, out);
      return;
    }
    erase(args, table, column, keys, engine());
  }

  static void erase(Args args, Table table, String column, List<Object> keys, Engine engine) {
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("keys", keys.size());
    long start = System.nanoTime();
    out.put("delete", engine.deleteKeys(table, column, keys));
    table.refresh();
    out.put("purge", engine.compact(table, table.sortOrder().isSorted()));
    table.refresh();
    long expireStart = System.nanoTime();
    Set<String> recorded = TableFiles.recorded(table); // before the expiry deletes the manifests that list them
    long cutoff = System.currentTimeMillis() + 1;
    table.expireSnapshots().expireOlderThan(cutoff).retainLast(1).commit();
    TableFiles.deleteUnreferenced(table, recorded);
    out.put("expire_seconds", Math.round((System.nanoTime() - expireStart) / 1e7) / 100.0);
    out.put("seconds", Math.round((System.nanoTime() - start) / 1e7) / 100.0);
    Verify.Erasure check = Verify.erasure(table, column, new HashSet<>(keys), recorded);
    out.put("erased_rows_read", check.rowsRead());
    out.put("erased_rows_stored", check.rowsStored());
    out.put("delete_files_left", check.deleteFilesLeft());
    out.put("replaced_files_left", check.replacedFilesLeft());
    out.put("verified", check.complete() ? "yes (no erased row read or stored, replaced files gone)" : "NO");
    report(args, out);
    if (!check.complete()) {
      throw new IllegalStateException(
          "erasure incomplete: " + check
              + (check.replacedFilesLeft() > 0
                  ? "; the replaced files left are referenced by a branch, a tag or a retained snapshot, or could not be deleted"
                  : ""));
    }
  }

  private static void stats(Args args) {
    Table table = Tables.load(args);
    String[] columns = args.require("columns").split(",");
    report(args, engine().stats(table, columns));
  }

  /**
   * Writes a demo warehouse (100% synthetic rows: an id, a group key and four doubles; tables with position
   * deletes, deletion vectors and equality deletes) and runs the maintenance on it, verifying each step.
   */
  private static void quickstart(Args args) {
    Engine engine = engine();
    String warehouse = Paths.get(args.get("warehouse", "/tmp/jitmaint-quickstart")).toAbsolutePath().toString();
    int files = Integer.parseInt(args.get("files", "8"));
    long rowsPerFile = Long.parseLong(args.get("rows-per-file", "2000000"));
    System.out.printf("jitmaint quickstart: %s, %d files x %,d rows under %s%n", engine.device(), files, rowsPerFile, warehouse);
    if (!Files.exists(Paths.get(warehouse, "eq1m"))) {
      engine.generate(warehouse, files, rowsPerFile);
    }
    HadoopTables tables = new HadoopTables(new Configuration());
    String[] steps = {
      "convert --table-path " + warehouse + "/eq1m --verify",
      "compact --table-path " + warehouse + "/pos05 --verify",
      "compact --table-path " + warehouse + "/dv05 --verify",
      "compact --table-path " + warehouse + "/mixed --verify",
    };
    for (String step : steps) {
      System.out.println("\n$ jitmaint " + step);
      if (run(step.split(" ")) != 0) {
        throw new IllegalStateException("quickstart step failed: jitmaint " + step);
      }
    }
    // erasure: the ids 0, 7, 14, ... of the first 70,000 rows
    Table none = tables.load(warehouse + "/none");
    Path keys = Paths.get(warehouse, "erase-keys.txt");
    try {
      Files.writeString(
          keys,
          java.util.stream.LongStream.range(0, 10_000).map(i -> i * 7).mapToObj(Long::toString).collect(Collectors.joining("\n")));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    String erase = "erase --table-path " + warehouse + "/none --column id --keys " + keys;
    System.out.println("\n$ jitmaint " + erase);
    if (run(erase.split(" ")) != 0) {
      throw new IllegalStateException("quickstart step failed: jitmaint " + erase);
    }
    System.out.printf("%nquickstart done: %s has %,d rows%n", none.name(), Verify.fingerprint(none).rows());
  }

  private static Engine engine() {
    Engine engine = Engine.load();
    if (engine == null) {
      throw new IllegalStateException(
          "this jitmaint build has no engine (built without TORNADOVM_HOME): use the release or the Docker image");
    }
    return engine;
  }

  /** The keys in a file, one per line, typed as the column is. */
  static List<Object> keys(Table table, String column, String file) {
    Type type = table.schema().findType(column);
    if (type == null) {
      throw new Args.UsageException("no column " + column + " in " + table.name());
    }
    List<Object> keys = new ArrayList<>();
    Set<String> seen = new HashSet<>();
    try {
      for (String line : Files.readAllLines(Paths.get(file))) {
        String s = line.strip();
        if (s.isEmpty() || !seen.add(s)) {
          continue;
        }
        keys.add(
            switch (type.typeId()) {
              case LONG -> Long.parseLong(s);
              case INTEGER -> Integer.parseInt(s);
              case STRING -> s;
              default -> throw new Args.UsageException(column + " is a " + type + " column: keys must be long, int or string");
            });
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot read --keys " + file, e);
    }
    return keys;
  }

  /** Prints the result as aligned lines, and writes it as JSON with {@code --json FILE}. */
  static void report(Args args, Map<String, Object> out) {
    int width = out.keySet().stream().mapToInt(String::length).max().orElse(0);
    out.forEach((k, v) -> System.out.printf(Locale.ROOT, "  %-" + width + "s  %s%n", k, v));
    if (args.has("json")) {
      try {
        Files.writeString(Paths.get(args.get("json")), Json.of(out) + "\n");
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }
}

/*
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 */
package ai.beestream.maint;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * What maintenance of a table would cost on one GPU against Spark on a CPU instance of similar price, from the
 * table's metadata and the rates measured on AWS (bench/REPORT.md). An estimate, not a measurement: the
 * measured speedups vary with the table's layout and deletes, so it gives the measured range, and {@code jitmaint
 * compact} on the table itself is the real number.
 */
final class Estimate {
  private Estimate() {}

  /**
   * The GPU's fixed cost per command (device set-up, kernel compilation on first use), measured on a g6e.4xlarge
   * by the product's own validation run (bench/VALIDATION.md): a 0.5 GB compaction took 2.0 s and a 16M-row
   * conversion 2.8 s, against a throughput-only estimate near zero. It dominates small tables.
   */
  static final double GPU_START_SECONDS = 1.5;

  /** The measured rates and the prices they are priced at; each with where it was measured. */
  record Rates(
      double gpuSortedGbPerSec, // dsops: store_sales SF100, sorted compaction, L40S (g6e), slowest warm run
      double binPackOverCpuMin, // compaction: Spark on Xeon 6 over the GPU, tpcds10/tpch10/wh100m sets
      double binPackOverCpuMax,
      double sortedOverCpuMin, // dsops: sorted compaction, Spark on Xeon 6 over the GPU, three delete layouts
      double sortedOverCpuMax,
      double gpuConvertRowsPerSec, // dsops: equality deletes -> vectors, 282M live rows, slowest warm run
      double cpuTwinConvertRowsPerSec, // the same conversion on the CPU (the engine's CPU twin), fastest warm run
      double gpuPricePerHour, // g6e.4xlarge (1x L40S, 16 vCPUs), eu-north-1 on-demand
      double cpuPricePerHour, // m8id.8xlarge (Xeon 6, 32 vCPUs), eu-north-1 on-demand
      String gpuInstance,
      String cpuInstance) {}

  static final Rates MEASURED =
      new Rates(
          14.6 / 27.6,
          37.8 / 22.2,
          51.1 / 5.3,
          77.4 / 26.0,
          82.6 / 27.0,
          282_240_138 / 0.477,
          282_240_138 / 1.036,
          3.187,
          2.218,
          "g6e.4xlarge (L40S)",
          "m8id.8xlarge (Xeon 6)");

  /** The estimate for one table: a map of named lines, in print order. */
  static Map<String, String> of(TableProfile p, Rates r, boolean sorted) {
    Map<String, String> out = new LinkedHashMap<>();
    double gb = p.dataBytes() / 1e9;
    double gpuSeconds = GPU_START_SECONDS + gb / r.gpuSortedGbPerSec();
    double lo = sorted ? r.sortedOverCpuMin() : r.binPackOverCpuMin();
    double hi = sorted ? r.sortedOverCpuMax() : r.binPackOverCpuMax();
    out.put("table", p.name());
    out.put("data", String.format(Locale.ROOT, "%.2f GB in %d files, %,d rows", gb, p.dataFiles(), p.rows()));
    out.put(
        "deletes",
        String.format(
            Locale.ROOT,
            "%d position-delete files, %d deletion vectors, %d equality-delete files (%,d delete records)",
            p.positionDeleteFiles(),
            p.deletionVectors(),
            p.equalityDeleteFiles(),
            p.deleteRecords()));
    String kind = sorted ? "sorted compaction" : "compaction";
    out.put(
        kind + ", GPU",
        String.format(
            Locale.ROOT, "~%.0f s on %s, ~$%.4f", gpuSeconds, r.gpuInstance(), dollars(gpuSeconds, r.gpuPricePerHour())));
    out.put(
        kind + ", Spark on CPU",
        String.format(
            Locale.ROOT,
            "~%.0f-%.0f s on %s, ~$%.4f-%.4f",
            gpuSeconds * lo,
            gpuSeconds * hi,
            r.cpuInstance(),
            dollars(gpuSeconds * lo, r.cpuPricePerHour()),
            dollars(gpuSeconds * hi, r.cpuPricePerHour())));
    out.put(
        kind + ", GPU saves",
        String.format(
            Locale.ROOT,
            "%.1f-%.1fx time, %.1f-%.1fx cost",
            lo,
            hi,
            lo * r.cpuPricePerHour() / r.gpuPricePerHour(),
            hi * r.cpuPricePerHour() / r.gpuPricePerHour()));
    if (p.equalityDeleteFiles() > 0) {
      double gpu = GPU_START_SECONDS + p.rows() / r.gpuConvertRowsPerSec();
      double twin = p.rows() / r.cpuTwinConvertRowsPerSec();
      out.put(
          "convert equality deletes",
          String.format(
              Locale.ROOT,
              "~%.1f s on the GPU, ~%.1f s on the CPU twin (rewrites no data files)",
              gpu,
              twin));
    }
    if (!p.unsupported().isEmpty()) {
      out.put("note", "the GPU rewrite does not support this table: " + String.join("; ", p.unsupported()));
    }
    out.put(
        "basis",
        "measured on AWS (bench/REPORT.md); the speedup range depends on the table's layout and deletes, "
            + "so run 'jitmaint compact --dry-run' and then 'jitmaint compact' for the real number");
    return out;
  }

  static double dollars(double seconds, double pricePerHour) {
    return seconds / 3600.0 * pricePerHour;
  }
}

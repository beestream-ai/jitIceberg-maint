/*
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 */
package ai.beestream.maint;

import java.util.Collection;
import java.util.Map;
import org.apache.iceberg.Table;

/**
 * The maintenance operations, as the engine (jitIceberg's GPU module) runs them. Loaded by name so the CLI
 * builds and runs its CPU-only commands where the engine's GPU module is not built.
 */
public interface Engine {
  String GPU_ENGINE = "ai.beestream.maint.gpu.TornadoEngine";

  /** Where the work would run: a GPU's name, or why there is none (the CPU twin then converts). */
  String device();

  boolean gpu();

  /** One commit rewriting the table's data files with every delete applied; bin-pack or in its sort order. */
  Map<String, Object> compact(Table table, boolean sorted);

  /** Equality deletes to deletion vectors (v3) or position deletes (v2), one commit, no data file rewritten. */
  Map<String, Object> convert(Table table);

  /** Deletes the rows whose column holds one of the keys, as deletion vectors, without a rewrite. */
  Map<String, Object> deleteKeys(Table table, String column, Collection<?> keys);

  /** Distinct-value sketches of the columns, written to the table's Puffin statistics. */
  Map<String, Object> stats(Table table, String... columns);

  /** Writes the quickstart's tables (100% synthetic) under the warehouse. */
  void generate(String warehouse, int files, long rowsPerFile);

  static Engine load() {
    try {
      return (Engine) Class.forName(GPU_ENGINE).getDeclaredConstructor().newInstance();
    } catch (ReflectiveOperationException | LinkageError e) {
      return null;
    }
  }
}

/*
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 */
package ai.beestream.maint;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.util.ThreadPools;

/**
 * The data and delete files a table's snapshots know, and the removal of those no snapshot reads any more.
 *
 * <p>Snapshot expiry alone does not remove the files a compaction replaced: it deletes a file only once the snapshot
 * that removed it has expired, and the compaction's snapshot is the current one.
 */
final class TableFiles {
  private TableFiles() {}

  /** The locations of every data and delete file that a snapshot of the table reads or removed. */
  static Set<String> recorded(Table table) {
    Set<String> files = referenced(table);
    for (Snapshot snapshot : table.snapshots()) {
      SnapshotChanges changes =
          SnapshotChanges.builderFor(table).snapshot(snapshot).executeWith(ThreadPools.getWorkerPool()).build();
      changes.removedDataFiles().forEach(f -> files.add(f.location()));
      changes.removedDeleteFiles().forEach(f -> files.add(f.location()));
    }
    return files;
  }

  /** The locations of every data and delete file that a snapshot of the table (of any branch or tag) reads. */
  static Set<String> referenced(Table table) {
    return live(table, table.snapshots());
  }

  /** The locations of every data and delete file that the current snapshot reads. */
  static Set<String> current(Table table) {
    return table.currentSnapshot() == null ? Set.of() : live(table, List.of(table.currentSnapshot()));
  }

  /** Deletes the given files that no snapshot of the table reads; a file that cannot be deleted is logged and stays. */
  static void deleteUnreferenced(Table table, Set<String> files) {
    table.refresh();
    Set<String> unreferenced = new HashSet<>(files);
    unreferenced.removeAll(referenced(table));
    CatalogUtil.deleteFiles(table.io(), unreferenced, "replaced");
  }

  private static Set<String> live(Table table, Iterable<Snapshot> snapshots) {
    Set<String> files = new HashSet<>();
    Set<String> manifestsRead = new HashSet<>();
    for (Snapshot snapshot : snapshots) {
      for (ManifestFile manifest : snapshot.allManifests(table.io())) {
        if (!manifestsRead.add(manifest.path())) {
          continue;
        }
        try (CloseableIterable<String> paths = ManifestFiles.readPaths(manifest, table.io(), table.specs())) {
          paths.forEach(files::add);
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }
    }
    return files;
  }
}

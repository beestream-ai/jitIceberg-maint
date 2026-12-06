/*
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 */
package ai.beestream.maint;

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopTables;

/**
 * Loads the table a command works on, from a path or through a catalog:
 *
 * <pre>
 *   --table-path /data/wh/db/t                                   a table in a Hadoop file system location
 *   --catalog hadoop --warehouse s3://bucket/wh --table db.t     a Hadoop catalog
 *   --catalog glue   --warehouse s3://bucket/wh --table db.t     AWS Glue (S3FileIO)
 *   --catalog rest   --uri https://... --table db.t              an Iceberg REST catalog
 *   --catalog.&lt;key&gt; value                                       any further catalog property
 * </pre>
 */
final class Tables {
  private Tables() {}

  static Table load(Args args) {
    if (args.has("table-path")) {
      return new HadoopTables(new Configuration()).load(args.get("table-path"));
    }
    String type = args.get("catalog");
    if (type == null) {
      throw new Args.UsageException("give --table-path, or --catalog with --table");
    }
    Catalog catalog = catalog(type, args);
    return catalog.loadTable(TableIdentifier.parse(args.require("table")));
  }

  static Catalog catalog(String type, Args args) {
    Map<String, String> props = new LinkedHashMap<>(catalogProperties(type, args));
    return CatalogUtil.buildIcebergCatalog("jitmaint", props, new Configuration());
  }

  /** The catalog properties for a {@code --catalog} type, before any {@code --catalog.<key>} overrides. */
  static Map<String, String> catalogProperties(String type, Args args) {
    Map<String, String> props = new LinkedHashMap<>();
    switch (type) {
      case "hadoop" -> {
        props.put(CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogUtil.ICEBERG_CATALOG_TYPE_HADOOP);
        props.put("warehouse", args.require("warehouse"));
      }
      case "glue" -> {
        props.put("catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog");
        props.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        props.put("warehouse", args.require("warehouse"));
      }
      case "rest" -> {
        props.put(CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogUtil.ICEBERG_CATALOG_TYPE_REST);
        props.put("uri", args.require("uri"));
        if (args.has("warehouse")) {
          props.put("warehouse", args.get("warehouse"));
        }
      }
      default -> throw new Args.UsageException("unknown --catalog " + type + " (hadoop, glue or rest)");
    }
    props.putAll(args.prefixed("catalog."));
    return props;
  }
}

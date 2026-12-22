/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.olake.iceberg;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.primitives.Ints;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.util.PropertyUtil;
import io.olake.iceberg.tableoperator.ParquetLayoutAppenderFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT;
import static org.apache.iceberg.TableProperties.DELETE_PARQUET_ROW_GROUP_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES_DEFAULT;
import static org.apache.iceberg.TableProperties.DEFAULT_FILE_FORMAT_DEFAULT;
import static org.apache.iceberg.TableProperties.FORMAT_VERSION;


/**
 * @author Ismail Simsek
 */
public class IcebergUtil {
  protected static final Logger LOGGER = LoggerFactory.getLogger(IcebergUtil.class);
  protected static final ObjectMapper jsonObjectMapper = new ObjectMapper();
  protected static final DateTimeFormatter dtFormater = DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);


  /** Creates the namespace if it does not already exist, ignoring transient catalog conflicts. */
  private static void ensureNamespace(Catalog icebergCatalog, TableIdentifier tableIdentifier) {
    if (((SupportsNamespaces) icebergCatalog).namespaceExists(tableIdentifier.namespace())) {
      return;
    }
    // multiple threads can try to create the namespace concurrently;
    // AlreadyExists means another thread won the race, which is fine.
    try {
      ((SupportsNamespaces) icebergCatalog).createNamespace(tableIdentifier.namespace());
      LOGGER.warn("Created namespace:'{}'", tableIdentifier.namespace());
    } catch (AlreadyExistsException e) {
      LOGGER.debug("Namespace '{}' already exists", tableIdentifier.namespace());
    } catch (software.amazon.awssdk.services.glue.model.ConcurrentModificationException e) {
      LOGGER.debug("Namespace '{}' is being created concurrently, proceeding", tableIdentifier.namespace());
    }
  }

  public static Table createIcebergTable(Catalog icebergCatalog, TableIdentifier tableIdentifier, Schema schema) {
    ensureNamespace(icebergCatalog, tableIdentifier);
    return icebergCatalog.createTable(tableIdentifier, schema);
  }

  public static Table createIcebergTable(Catalog icebergCatalog, TableIdentifier tableIdentifier,
                                         Schema schema, String writeFormat) {
    return createIcebergTable(icebergCatalog, tableIdentifier, schema, writeFormat, Collections.emptyList());
  }

  public static Table createIcebergTable(Catalog icebergCatalog, TableIdentifier tableIdentifier,
                                         Schema schema, String writeFormat, List<Map<String, String>> partitionTransforms) {
    return createIcebergTable(icebergCatalog, tableIdentifier, schema, writeFormat, partitionTransforms, 2);
  }

  /**
   * @param formatVersion table format version to create at. Deletion vectors need 3;
   *                      every other delete mode works on 2. Callers derive this from
   *                      {@code DeleteMode.minimumFormatVersion()} - see
   *                      {@code OlakeRowsIngester.loadOrCreateTable}.
   */
  public static Table createIcebergTable(Catalog icebergCatalog, TableIdentifier tableIdentifier,
                                         Schema schema, String writeFormat, List<Map<String, String>> partitionTransforms,
                                         int formatVersion) {

    LOGGER.warn("Creating table:'{}'\nschema:{}\nrowIdentifier:{}\nformatVersion:{}", tableIdentifier, schema,
        schema.identifierFieldNames(), formatVersion);

    ensureNamespace(icebergCatalog, tableIdentifier);

    // If we have partition transforms, create a PartitionSpec
    if (partitionTransforms.isEmpty()) {
      // No partitioning - create a table as before
      return icebergCatalog.buildTable(tableIdentifier, schema)
              .withProperty(FORMAT_VERSION, String.valueOf(formatVersion))
              .withProperty(DEFAULT_FILE_FORMAT, writeFormat.toLowerCase(Locale.ENGLISH))
              .withSortOrder(IcebergUtil.getIdentifierFieldsAsSortOrder(schema))
              .create();
    } else {
      // Create a table with partitioning
      LOGGER.info("Creating table with partitioning: {}", partitionTransforms);
      
      // Start building the table
      PartitionSpec.Builder specBuilder = PartitionSpec.builderFor(schema);
      
      // Apply each partition transform in order
      for (Map<String, String> partitionDef : partitionTransforms) {
        String field = partitionDef.get("field");
        String transform = partitionDef.get("transform").toLowerCase(Locale.ENGLISH);
        
        // Apply the appropriate transform based on the specified type
        switch (transform) {
          case "identity":
            specBuilder.identity(field);
            break;
          case "year":
            specBuilder.year(field);
            break;
          case "month":
            specBuilder.month(field);
            break;
          case "day":
            specBuilder.day(field);
            break;
          case "hour":
            specBuilder.hour(field);
            break;
          default:
            // Handle more complex transforms like bucket[N] or truncate[N]
            if (transform.startsWith("bucket[") && transform.endsWith("]")) {
              try {
                int numBuckets = Integer.parseInt(transform.substring(7, transform.length() - 1));
                specBuilder.bucket(field, numBuckets);
              } catch (NumberFormatException e) {
                LOGGER.warn("Invalid bucket transform: {}. Using identity transform instead.", transform);
                specBuilder.identity(field);
              }
            } else if (transform.startsWith("truncate[") && transform.endsWith("]")) {
              try {
                int width = Integer.parseInt(transform.substring(9, transform.length() - 1));
                specBuilder.truncate(field, width);
              } catch (NumberFormatException e) {
                LOGGER.warn("Invalid truncate transform: {}. Using identity transform instead.", transform);
                specBuilder.identity(field);
              }
            } else {
              LOGGER.warn("Unknown transform: {}. Using identity transform instead.", transform);
              specBuilder.identity(field);
            }
        }
      }
      
      // Create the table with the partition spec
      return icebergCatalog.buildTable(tableIdentifier, schema)
              .withProperty(FORMAT_VERSION, String.valueOf(formatVersion))
              .withProperty(DEFAULT_FILE_FORMAT, writeFormat.toLowerCase(Locale.ENGLISH))
              .withPartitionSpec(specBuilder.build())
              .withSortOrder(IcebergUtil.getIdentifierFieldsAsSortOrder(schema))
              .create();
    }
  }

  private static SortOrder getIdentifierFieldsAsSortOrder(Schema schema) {
    SortOrder.Builder sob = SortOrder.builderFor(schema);
    for (String fieldName : schema.identifierFieldNames()) {
      sob = sob.asc(fieldName);
    }

    return sob.build();
  }

  public static Optional<Table> loadIcebergTable(Catalog icebergCatalog, TableIdentifier tableId) {
    try {
      Table table = icebergCatalog.loadTable(tableId);
      return Optional.of(table);
    } catch (NoSuchTableException e) {
      LOGGER.debug("Table not found: {}", tableId.toString());
      return Optional.empty();
    }
  }

  public static FileFormat getTableFileFormat(Table icebergTable) {
    String formatAsString = icebergTable.properties().getOrDefault(DEFAULT_FILE_FORMAT, DEFAULT_FILE_FORMAT_DEFAULT);
    return FileFormat.valueOf(formatAsString.toUpperCase(Locale.ROOT));
  }

  // Parquet layout limits, set as table properties or destination write properties. 0 or less turns
  // a limit off. See ParquetLayoutAppenderFactory.

  /**
   * Raw bytes per column, since Parquet last checked page sizes, after which it is made to check. 2 MiB
   * is above what Parquet buffers between its own checks for rows up to about 20 KB (100 rows), so
   * those keep exactly the pages Parquet gives them; a smaller budget cuts their pages to about 1 MiB,
   * which compressed 10 KB text rows 7% worse. Pages of larger rows stay under page size + 2 MiB + one value.
   */
  public static final String PAGE_CHECK_BYTES = "olake.write.parquet.page-check-bytes";
  public static final long PAGE_CHECK_BYTES_DEFAULT = 2L * 1024L * 1024L;

  /** Rows of at least this many raw bytes count towards {@link #ROW_GROUP_MAX_LARGE_ROW_BYTES}. */
  public static final String LARGE_ROW_BYTES = "olake.write.parquet.large-row-bytes";
  public static final long LARGE_ROW_BYTES_DEFAULT = 32L * 1024L;

  /** A row group ends once its large rows hold this many raw bytes. */
  public static final String ROW_GROUP_MAX_LARGE_ROW_BYTES = "olake.write.parquet.row-group-max-large-row-bytes";
  public static final long ROW_GROUP_MAX_LARGE_ROW_BYTES_DEFAULT = 512L * 1024L * 1024L;

  /** A row group ends once it holds this many raw bytes in total. */
  public static final String ROW_GROUP_MAX_UNCOMPRESSED_BYTES = "olake.write.parquet.row-group-max-uncompressed-bytes";
  public static final long ROW_GROUP_MAX_UNCOMPRESSED_BYTES_DEFAULT = 1024L * 1024L * 1024L;

  private static final String PARQUET_ROW_GROUP_CHECK_MAX_RECORD_COUNT = "write.parquet.row-group-check-max-record-count";

  /** Server config keys with this prefix are writer defaults, without the prefix. */
  public static final String WRITE_DEFAULT_PREFIX = "olake.write-default.";

  // Writer defaults from the destination config. Table properties override them.
  private static final Map<String, String> WRITE_DEFAULTS = new ConcurrentHashMap<>();

  public static void setWriteDefaults(Map<String, String> defaults) {
    WRITE_DEFAULTS.clear();
    WRITE_DEFAULTS.putAll(defaults);
  }

  /** Writer config for a table: destination write defaults, overridden by the table's own properties. */
  public static Map<String, String> writerConfig(Map<String, String> tableProperties) {
    Map<String, String> config = new HashMap<>(WRITE_DEFAULTS);
    config.putAll(tableProperties);
    config.put("write.metadata.metrics.column.file_path", "full");
    return config;
  }

  public static GenericAppenderFactory getTableAppender(Table icebergTable) {
    final Set<Integer> identifierFieldIds = icebergTable.schema().identifierFieldIds();
    final boolean hasIdentifiers = identifierFieldIds != null && !identifierFieldIds.isEmpty();
    final int[] equalityFieldIds = hasIdentifiers ? Ints.toArray(identifierFieldIds) : null;
    final Schema eqDeleteRowSchema = hasIdentifiers
        ? TypeUtil.select(icebergTable.schema(), Sets.newHashSet(identifierFieldIds))
        : null;

    Map<String, String> config = writerConfig(icebergTable.properties());
    long pageCheckBytes = PropertyUtil.propertyAsLong(config, PAGE_CHECK_BYTES, PAGE_CHECK_BYTES_DEFAULT);
    long largeRowBytes = PropertyUtil.propertyAsLong(config, LARGE_ROW_BYTES, LARGE_ROW_BYTES_DEFAULT);
    long maxLargeRowBytes = PropertyUtil.propertyAsLong(config, ROW_GROUP_MAX_LARGE_ROW_BYTES,
        ROW_GROUP_MAX_LARGE_ROW_BYTES_DEFAULT);
    long maxUncompressedBytes = PropertyUtil.propertyAsLong(config, ROW_GROUP_MAX_UNCOMPRESSED_BYTES,
        ROW_GROUP_MAX_UNCOMPRESSED_BYTES_DEFAULT);
    long maxCompressedBytes = PropertyUtil.propertyAsLong(config, PARQUET_ROW_GROUP_SIZE_BYTES,
        PARQUET_ROW_GROUP_SIZE_BYTES_DEFAULT);

    // Pages: without the hook, the only way to keep large rows out of one page is for Parquet to
    // check page sizes after every row. Same page sizes, more CPU on tables with small rows.
    boolean checkPages = pageCheckBytes > 0 && ParquetLayoutAppenderFactory.Hooks.canForcePageChecks();
    if (pageCheckBytes > 0 && !checkPages) {
      LOGGER.warn("Cannot force Parquet page size checks in this Iceberg/Parquet version; checking after every row instead");
      config.putIfAbsent(PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT, "1");
      config.putIfAbsent(PARQUET_ROW_GROUP_CHECK_MAX_RECORD_COUNT, "1");
    }

    // Row groups: without the hook, Iceberg's own (mostly compressed) size check stays in charge.
    boolean wantsRowGroupLimits = maxLargeRowBytes > 0 || maxUncompressedBytes > 0;
    boolean endRowGroups = wantsRowGroupLimits && ParquetLayoutAppenderFactory.Hooks.canEndRowGroups();
    if (wantsRowGroupLimits && !endRowGroups) {
      LOGGER.warn("Cannot end Parquet row groups early in this Iceberg version; using {} only", PARQUET_ROW_GROUP_SIZE_BYTES);
    }
    if (endRowGroups) {
      // Delete files fall back to the data row group size; keep them on the configured value.
      config.putIfAbsent(DELETE_PARQUET_ROW_GROUP_SIZE_BYTES, String.valueOf(maxCompressedBytes));
      // ParquetLayoutAppenderFactory ends data row groups itself, at any of the limits.
      config.put(PARQUET_ROW_GROUP_SIZE_BYTES, String.valueOf(Integer.MAX_VALUE));
    }

    if (!checkPages && !endRowGroups) {
      return new GenericAppenderFactory(icebergTable.schema(), icebergTable.spec(), equalityFieldIds,
          eqDeleteRowSchema, null).setAll(config);
    }
    ParquetLayoutAppenderFactory.Limits limits = new ParquetLayoutAppenderFactory.Limits(
        checkPages ? pageCheckBytes : 0L,
        largeRowBytes,
        endRowGroups ? maxLargeRowBytes : 0L,
        endRowGroups ? maxUncompressedBytes : 0L,
        maxCompressedBytes);
    return new ParquetLayoutAppenderFactory(icebergTable.schema(), icebergTable.spec(), equalityFieldIds,
        eqDeleteRowSchema, null, limits).setAll(config);
  }

  public static OutputFileFactory getTableOutputFileFactory(Table icebergTable, FileFormat format) {
    return OutputFileFactory.builderFor(icebergTable,
            IcebergUtil.partitionId(), 1L)
        .defaultSpec(icebergTable.spec())
        .operationId(UUID.randomUUID().toString())
        .format(format)
        .build();
  }

  public static int partitionId() {
    return Integer.parseInt(dtFormater.format(Instant.now()));
  }

  public static boolean dropIcebergTable(String namespace, String tableName, Catalog icebergCatalog) {
    try{
      TableIdentifier tableID = TableIdentifier.of(namespace, tableName);
      // Check if table exists
      if (!icebergCatalog.tableExists(tableID)) {
        LOGGER.warn("Table not found: {}", tableID.toString());
        return false;
      }
      return icebergCatalog.dropTable(tableID, false);
    } catch(Exception e){
      LOGGER.error("Failed to drop table {}.{}: {}", namespace, tableName, e.getMessage());
      throw new RuntimeException("Failed to drop table: " + namespace + "." + tableName, e);
    }
  }

}

package io.olake.iceberg.tableoperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.types.Types;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.io.LocalInputFile;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.olake.iceberg.IcebergUtil;

/**
 * Page and row group sizes of the Parquet files written through IcebergUtil.getTableAppender, read
 * back from the files. Pinned to the Iceberg and parquet-java versions in the pom: if an upgrade
 * renames the private members the factory uses, the hook test fails here first.
 */
class ParquetLayoutAppenderFactoryTest {
  private static final long KiB = 1024L;
  private static final long MiB = 1024L * KiB;
  private static final long PAGE_SIZE = MiB; // write.parquet.page-size-bytes default
  private static final long PAGE_CHECK = IcebergUtil.PAGE_CHECK_BYTES_DEFAULT;

  private static final Schema SCHEMA = new Schema(List.of(
      Types.NestedField.required(1, "_olake_id", Types.StringType.get()),
      Types.NestedField.optional(2, "data", Types.StringType.get()),
      Types.NestedField.optional(3, "n", Types.LongType.get())), Set.of(1));

  @TempDir
  Path dir;

  private int tables = 0;

  @Test
  @DisplayName("the private Iceberg and parquet-java members the factory uses exist")
  void hooksResolve() {
    assertTrue(ParquetLayoutAppenderFactory.Hooks.canForcePageChecks());
    assertTrue(ParquetLayoutAppenderFactory.Hooks.canEndRowGroups());
  }

  @Test
  @DisplayName("large values after many small rows do not share a page")
  void skewedRowsKeepPagesSmall() throws Exception {
    List<String> values = new ArrayList<>();
    addRows(values, 5_000, 1_000);           // small rows: Parquet schedules its next check far ahead
    addRows(values, 12, 2 * (int) MiB);      // then 2 MB documents
    addRows(values, 5_000, 1_000);
    for (int i = 0; i < 60; i++) {           // rows just under the 32 KiB large-row size
      addRows(values, 1, 20_000 + 200 * i);
    }
    addRows(values, 4, 6 * (int) MiB);       // then a few 6 MB documents
    addRows(values, 300, 100);

    File withCheck = write(table(Map.of()), values);
    assertPagesBounded(withCheck, values);

    // Without the forced check the same rows put several large documents in one page.
    File without = write(table(Map.of(IcebergUtil.PAGE_CHECK_BYTES, "0")), values);
    assertTrue(maxPageBytes(without) > 3 * 2 * MiB,
        "expected the unpatched writer to put several 2 MB values in one page");
  }

  @Test
  @DisplayName("multi-byte UTF-8 values are counted in bytes, not characters")
  void unicodeRowsKeepPagesSmall() throws Exception {
    assertEquals(2 + 3 + 4, ParquetLayoutAppenderFactory.utf8Length("é€😀", 0, 4));
    // short strings count chars; long ones are sampled and land close to the exact byte count
    assertEquals(4 + 4, ParquetLayoutAppenderFactory.estimatedSize("é€😀"));
    String mixed = ("{\"note\":\"" + "配送済み".repeat(50) + "\"}").repeat(400);
    long exact = mixed.getBytes(StandardCharsets.UTF_8).length;
    long estimate = ParquetLayoutAppenderFactory.utf8Length(mixed);
    assertTrue(Math.abs(estimate - exact) <= exact / 50, "estimate " + estimate + ", exact " + exact);
    List<String> values = new ArrayList<>();
    addRows(values, 3_000, 500);
    String unit = "日本語のテキスト€😀";        // 3 and 4 byte characters
    for (int i = 0; i < 20; i++) {
      values.add(unit.repeat(40_000) + i);   // about 1.4 MB of UTF-8 in about 0.4 M chars
    }
    values.add(null);
    values.add("");
    addRows(values, 2_000, 500);
    assertPagesBounded(write(table(Map.of()), values), values);
  }

  @Test
  @DisplayName("the check budget is per column, so wide rows of small values keep Parquet's schedule")
  void budgetIsPerColumn() throws Exception {
    List<Types.NestedField> fields = new ArrayList<>();
    fields.add(Types.NestedField.required(1, "_olake_id", Types.StringType.get()));
    for (int c = 0; c < 50; c++) {
      fields.add(Types.NestedField.optional(c + 2, "c" + c, Types.StringType.get()));
    }
    Schema wide = new Schema(fields, Set.of(1));
    Table table = new HadoopTables(new Configuration()).create(wide, PartitionSpec.unpartitioned(),
        Map.of(), dir.resolve("wide").toString());
    String value = "v".repeat(2_000);
    int rows = 5_000; // 2 KB per column per row: 512 KiB per column every 262 rows
    ParquetLayoutAppenderFactory.LayoutAppender appender = (ParquetLayoutAppenderFactory.LayoutAppender)
        appender(table, dir.resolve("wide.parquet").toFile());
    for (int r = 0; r < rows; r++) {
      GenericRecord record = GenericRecord.create(wide);
      record.set(0, "id-" + r);
      for (int c = 0; c < 50; c++) {
        record.set(c + 1, value + c);
      }
      appender.add(record);
    }
    appender.close();
    long perColumnChecks = rows / (PAGE_CHECK / 2_005);
    // A budget over the whole row (100 KB) would force a check every 5 rows: about 1,000 checks.
    assertTrue(appender.forcedPageChecks() <= perColumnChecks + 1,
        "forced checks " + appender.forcedPageChecks() + ", expected about " + perColumnChecks);
  }

  @Test
  @DisplayName("bytes from large rows end a row group")
  void largeRowsEndRowGroups() throws Exception {
    long cap = 8 * MiB;
    List<String> values = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      addRows(values, 200, 500);
      addRows(values, 1, 2 * (int) MiB);
    }
    File file = write(table(Map.of(IcebergUtil.ROW_GROUP_MAX_LARGE_ROW_BYTES, String.valueOf(cap))), values);
    List<long[]> groups = rowGroupRawBytes(file, values, 32 * KiB);
    assertTrue(groups.size() >= 5, "row groups: " + groups.size());
    for (long[] group : groups) {
      assertTrue(group[1] <= cap + 2 * MiB + 64, "large-row bytes in a row group: " + group[1]);
    }
    assertPagesBounded(file, values);
  }

  @Test
  @DisplayName("raw bytes in total end a row group of highly compressible small rows")
  void uncompressedCapEndsRowGroups() throws Exception {
    long cap = 4 * MiB;
    List<String> values = new ArrayList<>();
    addRows(values, 100_000, 200);
    File file = write(table(Map.of(IcebergUtil.ROW_GROUP_MAX_UNCOMPRESSED_BYTES, String.valueOf(cap))), values);
    List<long[]> groups = rowGroupRawBytes(file, values, Long.MAX_VALUE);
    assertTrue(groups.size() >= 5, "row groups: " + groups.size());
    for (long[] group : groups) {
      assertTrue(group[0] <= cap + 1_000, "raw bytes in a row group: " + group[0]);
    }
  }

  @Test
  @DisplayName("write.parquet.row-group-size-bytes still ends row groups of incompressible rows")
  void compressedLimitStillApplies() throws Exception {
    long limit = 2 * MiB;
    Random random = new Random(7);
    List<String> values = new ArrayList<>();
    for (int i = 0; i < 2_000; i++) {
      byte[] bytes = new byte[7_500];
      random.nextBytes(bytes);
      values.add(java.util.Base64.getEncoder().encodeToString(bytes)); // 10 KB, does not compress
    }
    File file = write(table(Map.of("write.parquet.row-group-size-bytes", String.valueOf(limit))), values);
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file.toPath()))) {
      List<BlockMetaData> blocks = reader.getRowGroups();
      assertTrue(blocks.size() >= 6, "row groups: " + blocks.size());
      for (BlockMetaData block : blocks) {
        assertTrue(block.getCompressedSize() <= limit + ParquetLayoutAppenderFactory.LENGTH_CHECK_BYTES + 64 * KiB,
            "compressed row group: " + block.getCompressedSize());
      }
    }
  }

  @Test
  @DisplayName("small rows keep the same page layout as without the forced check")
  void smallRowsLayoutUnchanged() throws Exception {
    List<String> values = new ArrayList<>();
    addRows(values, 200_000, 120);
    long[] with = pageStats(write(table(Map.of()), values));
    long[] without = pageStats(write(table(Map.of(IcebergUtil.PAGE_CHECK_BYTES, "0")), values));
    assertTrue(with[1] <= PAGE_SIZE + PAGE_CHECK, "largest page " + with[1]);
    assertTrue(Math.abs(with[0] - without[0]) <= Math.max(2, without[0] / 5),
        "pages with check " + with[0] + ", without " + without[0]);
  }

  @Test
  @DisplayName("a budget above Parquet's own check interval leaves mid-size rows' pages unchanged")
  void midSizeRowsKeepParquetPaging() throws Exception {
    // 8 KB rows: Parquet checks every 100 rows (about 800 KB), so a 2 MiB budget is never reached
    // between its own checks. Counting from the last forced check only would cut pages short.
    List<String> values = new ArrayList<>();
    addRows(values, 6_000, 8 * 1024);
    long[] with = pageStats(write(table(Map.of(IcebergUtil.PAGE_CHECK_BYTES, String.valueOf(2 * MiB))), values));
    long[] without = pageStats(write(table(Map.of(IcebergUtil.PAGE_CHECK_BYTES, "0")), values));
    assertEquals(without[0], with[0], "data pages");
    assertEquals(without[1], with[1], "largest page");
  }

  @Test
  @DisplayName("all limits off gives Iceberg's own appender factory")
  void limitsOffUseIcebergFactory() {
    Table table = table(Map.of(IcebergUtil.PAGE_CHECK_BYTES, "0",
        IcebergUtil.ROW_GROUP_MAX_LARGE_ROW_BYTES, "0",
        IcebergUtil.ROW_GROUP_MAX_UNCOMPRESSED_BYTES, "0"));
    assertSame(GenericAppenderFactory.class, IcebergUtil.getTableAppender(table).getClass());
    assertInstanceOf(ParquetLayoutAppenderFactory.class, IcebergUtil.getTableAppender(table(Map.of())));
  }

  // ---------------------------------------------------------------------------------------------

  private Table table(Map<String, String> properties) {
    Map<String, String> props = new HashMap<>(properties);
    props.putIfAbsent("write.format.default", "parquet");
    return new HadoopTables(new Configuration()).create(SCHEMA, PartitionSpec.unpartitioned(), props,
        dir.resolve("t" + (tables++)).toString());
  }

  private FileAppender<Record> appender(Table table, File file) {
    return IcebergUtil.getTableAppender(table)
        .newAppender(EncryptedFiles.plainAsEncryptedOutput(Files.localOutput(file)), FileFormat.PARQUET);
  }

  private File write(Table table, List<String> values) throws Exception {
    File file = dir.resolve("f" + (tables++) + ".parquet").toFile();
    try (FileAppender<Record> appender = appender(table, file)) {
      for (int i = 0; i < values.size(); i++) {
        GenericRecord record = GenericRecord.create(SCHEMA);
        record.set(0, "id-" + i);
        record.set(1, values.get(i));
        record.set(2, (long) i);
        appender.add(record);
      }
    }
    return file;
  }

  private static void addRows(List<String> values, int count, int bytes) {
    String filler = "{\"state\":\"IN_TRANSIT\",\"hub\":\"BLR-01\"}";
    for (int i = 0; i < count; i++) {
      StringBuilder sb = new StringBuilder(bytes + 16);
      sb.append(values.size()).append(':');
      while (sb.length() < bytes) {
        sb.append(filler);
      }
      sb.setLength(bytes);
      values.add(sb.toString());
    }
  }

  private static long rawBytes(String value) {
    return value == null ? 0 : value.getBytes(StandardCharsets.UTF_8).length + 4L;
  }

  /** Every data page of the data column holds at most page size + check budget + its largest value. */
  private static void assertPagesBounded(File file, List<String> values) throws Exception {
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file.toPath()))) {
      ColumnDescriptor column = reader.getFileMetaData().getSchema().getColumns().get(1);
      int row = 0;
      PageReadStore group;
      while ((group = reader.readNextRowGroup()) != null) {
        PageReader pages = group.getPageReader(column);
        DataPage page;
        while ((page = pages.readPage()) != null) {
          long largest = 0;
          for (int r = row; r < row + page.getValueCount(); r++) {
            largest = Math.max(largest, rawBytes(values.get(r)));
          }
          long bound = PAGE_SIZE + PAGE_CHECK + largest + 16 * KiB;
          assertTrue(page.getUncompressedSize() <= bound, String.format(
              "page at row %d: %d values, %d bytes uncompressed, bound %d", row, page.getValueCount(),
              page.getUncompressedSize(), bound));
          row += page.getValueCount();
        }
      }
      assertEquals(values.size(), row);
    }
  }

  private static long maxPageBytes(File file) throws Exception {
    return pageStats(file)[1];
  }

  /** Data pages of the data column: {count, largest uncompressed size}. */
  private static long[] pageStats(File file) throws Exception {
    long count = 0;
    long largest = 0;
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file.toPath()))) {
      ColumnDescriptor column = reader.getFileMetaData().getSchema().getColumns().get(1);
      PageReadStore group;
      while ((group = reader.readNextRowGroup()) != null) {
        PageReader pages = group.getPageReader(column);
        DataPage page;
        while ((page = pages.readPage()) != null) {
          count++;
          largest = Math.max(largest, page.getUncompressedSize());
        }
      }
    }
    return new long[] {count, largest};
  }

  /** Per row group: {raw bytes of all rows, raw bytes of rows of at least largeRow bytes}. */
  private static List<long[]> rowGroupRawBytes(File file, List<String> values, long largeRow) throws Exception {
    List<long[]> groups = new ArrayList<>();
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file.toPath()))) {
      int row = 0;
      for (BlockMetaData block : reader.getRowGroups()) {
        long total = 0;
        long large = 0;
        for (int r = row; r < row + block.getRowCount(); r++) {
          // the whole row as the factory counts it: id, data and the 8-byte long
          long bytes = rawBytes("id-" + r) + rawBytes(values.get(r)) + 8;
          total += bytes;
          if (bytes >= largeRow) {
            large += bytes;
          }
        }
        groups.add(new long[] {total, large});
        row += block.getRowCount();
      }
    }
    return groups;
  }
}

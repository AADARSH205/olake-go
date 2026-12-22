package io.olake.iceberg;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Destination write_properties reach the writer config, and a table's own properties win. */
class WriterConfigTest {

  @AfterEach
  void clearDefaults() {
    IcebergUtil.setWriteDefaults(Map.of());
  }

  @Test
  void destinationDefaultsApplyAndTablePropertiesWin() {
    IcebergUtil.setWriteDefaults(Map.of(
        "write.target-file-size-bytes", "134217728",
        "write.parquet.compression-codec", "snappy",
        IcebergUtil.PAGE_CHECK_BYTES, "1048576"));

    Map<String, String> config = IcebergUtil.writerConfig(Map.of("write.parquet.compression-codec", "zstd"));

    assertEquals("134217728", config.get("write.target-file-size-bytes"));
    assertEquals("1048576", config.get(IcebergUtil.PAGE_CHECK_BYTES));
    assertEquals("zstd", config.get("write.parquet.compression-codec"));
  }

  @Test
  void setWriteDefaultsReplacesEarlierValues() {
    IcebergUtil.setWriteDefaults(Map.of("write.target-file-size-bytes", "134217728"));
    IcebergUtil.setWriteDefaults(Map.of("write.parquet.compression-codec", "snappy"));

    Map<String, String> config = IcebergUtil.writerConfig(Map.of());

    assertFalse(config.containsKey("write.target-file-size-bytes"));
    assertEquals("snappy", config.get("write.parquet.compression-codec"));
  }
}

package io.olake.iceberg.tableoperator;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Appender factory that keeps the Parquet pages and row groups of data files small enough for
 * every query engine, whatever the size of the rows.
 *
 * <p><b>Pages.</b> Parquet measures a page only at scheduled rows, and it schedules the next check
 * from the average row size so far. After many small rows the next check is thousands of rows away,
 * so a run of large values lands in one page of hundreds of MB. This factory counts the raw bytes
 * written to each column since Parquet last checked page sizes (on its own schedule or forced); when
 * any column reaches {@code pageCheckBytes}, it makes Parquet check page sizes right after that row.
 * A page then holds at most the page size, plus {@code pageCheckBytes}, plus one value. Rows that
 * Parquet's own schedule already sizes well never reach the budget, so their pages are unchanged.
 *
 * <p><b>Row groups.</b> Iceberg ends a row group on mostly compressed bytes, so a column that
 * compresses 50x or more gives row groups of several GiB uncompressed, which some readers cannot
 * batch. A row group here ends at the first of: {@code rowGroupMaxCompressedBytes} (Iceberg's
 * {@code write.parquet.row-group-size-bytes}), {@code rowGroupMaxLargeRowBytes} of bytes from rows of
 * at least {@code largeRowBytes}, or {@code rowGroupMaxUncompressedBytes} in total.
 *
 * <p>Iceberg and parquet-java expose neither hook, so both use private members, resolved once by
 * {@link Hooks}. {@code IcebergUtil.getTableAppender} checks {@link Hooks} before it builds the
 * writer properties and falls back to Parquet's own settings when a hook is missing, so a library
 * upgrade that renames a member degrades layout, never writes.
 *
 * <p>Delete files are untouched: they do not go through {@link #newAppender}.
 */
public class ParquetLayoutAppenderFactory extends GenericAppenderFactory {
  private static final Logger LOGGER = LoggerFactory.getLogger(ParquetLayoutAppenderFactory.class);

  /** Raw bytes between compressed-size checks; {@code length()} walks every column, so not per row. */
  static final long LENGTH_CHECK_BYTES = 1L << 20;

  private final Limits limits;
  private final int[] fixedWidths;

  public ParquetLayoutAppenderFactory(Schema schema, PartitionSpec spec, int[] equalityFieldIds,
      Schema eqDeleteRowSchema, Schema posDeleteRowSchema, Limits limits) {
    super(schema, spec, equalityFieldIds, eqDeleteRowSchema, posDeleteRowSchema);
    this.limits = limits;
    this.fixedWidths = fixedWidths(schema);
  }

  /**
   * Bytes per value of each top-level column, or -1 for variable-width columns (strings, binary,
   * nested types). Fixed-width columns need no per-value measuring: every value has the same size,
   * so Parquet's own average-based page check is already exact for them.
   */
  static int[] fixedWidths(Schema schema) {
    List<Types.NestedField> columns = schema.columns();
    int[] widths = new int[columns.size()];
    for (int i = 0; i < widths.length; i++) {
      Type type = columns.get(i).type();
      switch (type.typeId()) {
        case BOOLEAN:
          widths[i] = 1;
          break;
        case INTEGER:
        case FLOAT:
        case DATE:
          widths[i] = 4;
          break;
        case LONG:
        case DOUBLE:
        case TIME:
        case TIMESTAMP:
        case TIMESTAMP_NANO:
          widths[i] = 8;
          break;
        case UUID:
          widths[i] = 16;
          break;
        case FIXED:
          widths[i] = ((Types.FixedType) type).length();
          break;
        case DECIMAL:
          int precision = ((Types.DecimalType) type).precision();
          widths[i] = precision <= 9 ? 4 : precision <= 18 ? 8 : 16;
          break;
        default:
          widths[i] = -1;
      }
    }
    return widths;
  }

  @Override
  public FileAppender<Record> newAppender(EncryptedOutputFile encryptedOutputFile, FileFormat fileFormat) {
    FileAppender<Record> appender = super.newAppender(encryptedOutputFile, fileFormat);
    if (fileFormat != FileFormat.PARQUET || !Hooks.isParquetWriter(appender)) {
      return appender;
    }
    return new LayoutAppender(appender, limits, fixedWidths);
  }

  /** Limits for one table; 0 or less turns a limit off. */
  public static final class Limits {
    final long pageCheckBytes;
    final long largeRowBytes;
    final long rowGroupMaxLargeRowBytes;
    final long rowGroupMaxUncompressedBytes;
    final long rowGroupMaxCompressedBytes;

    public Limits(long pageCheckBytes, long largeRowBytes, long rowGroupMaxLargeRowBytes,
        long rowGroupMaxUncompressedBytes, long rowGroupMaxCompressedBytes) {
      this.pageCheckBytes = pageCheckBytes;
      this.largeRowBytes = largeRowBytes;
      this.rowGroupMaxLargeRowBytes = rowGroupMaxLargeRowBytes;
      this.rowGroupMaxUncompressedBytes = rowGroupMaxUncompressedBytes;
      this.rowGroupMaxCompressedBytes = rowGroupMaxCompressedBytes;
    }

    boolean checksPages() {
      return pageCheckBytes > 0;
    }

    /** True when this factory ends row groups itself (Iceberg's own size check is then turned off). */
    boolean endsRowGroups() {
      return rowGroupMaxLargeRowBytes > 0 || rowGroupMaxUncompressedBytes > 0;
    }

    @Override
    public String toString() {
      return "pageCheckBytes=" + pageCheckBytes + ", largeRowBytes=" + largeRowBytes
          + ", rowGroupMaxLargeRowBytes=" + rowGroupMaxLargeRowBytes
          + ", rowGroupMaxUncompressedBytes=" + rowGroupMaxUncompressedBytes
          + ", rowGroupMaxCompressedBytes=" + rowGroupMaxCompressedBytes;
    }
  }

  /** Private members of Iceberg's ParquetWriter and parquet-java's ColumnWriteStoreBase. */
  public static final class Hooks {
    private static final Class<?> PARQUET_WRITER = load("org.apache.iceberg.parquet.ParquetWriter");
    private static final Class<?> COLUMN_WRITE_STORE = load("org.apache.parquet.column.impl.ColumnWriteStoreBase");
    // ParquetWriter.flushRowGroup(boolean): what Iceberg calls when its own row group check fires
    private static final Method FLUSH_ROW_GROUP = method(PARQUET_WRITER, "flushRowGroup", boolean.class);
    // ParquetWriter.writeStore: the current row group's column store, replaced at each row group
    private static final Field WRITE_STORE = field(PARQUET_WRITER, "writeStore");
    // ColumnWriteStoreBase.rowCountForNextSizeCheck: endRecord() checks page sizes when the row count reaches it
    private static final Field NEXT_SIZE_CHECK = field(COLUMN_WRITE_STORE, "rowCountForNextSizeCheck");

    private Hooks() {
    }

    public static boolean canEndRowGroups() {
      return FLUSH_ROW_GROUP != null;
    }

    public static boolean canForcePageChecks() {
      return WRITE_STORE != null && NEXT_SIZE_CHECK != null;
    }

    static boolean isParquetWriter(Object appender) {
      return PARQUET_WRITER != null && PARQUET_WRITER.isInstance(appender);
    }

    private static Class<?> load(String name) {
      try {
        return Class.forName(name, false, ParquetLayoutAppenderFactory.class.getClassLoader());
      } catch (ClassNotFoundException | LinkageError e) {
        LOGGER.warn("Parquet layout hooks: class {} not found", name);
        return null;
      }
    }

    private static Method method(Class<?> owner, String name, Class<?>... args) {
      if (owner == null) {
        return null;
      }
      try {
        Method method = owner.getDeclaredMethod(name, args);
        method.setAccessible(true);
        return method;
      } catch (ReflectiveOperationException | RuntimeException e) {
        LOGGER.warn("Parquet layout hooks: {}.{} not found", owner.getName(), name);
        return null;
      }
    }

    private static Field field(Class<?> owner, String name) {
      if (owner == null) {
        return null;
      }
      try {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        return field;
      } catch (ReflectiveOperationException | RuntimeException e) {
        LOGGER.warn("Parquet layout hooks: {}.{} not found", owner.getName(), name);
        return null;
      }
    }
  }

  /** Wraps one Parquet data file's appender. */
  static final class LayoutAppender implements FileAppender<Record> {
    private final FileAppender<Record> delegate;
    private final Limits limits;
    private final int[] fixedWidths;
    private final boolean checkPages;
    private final boolean endRowGroups;

    // raw bytes written to each top-level column since Parquet last checked page sizes
    private long[] columnBytesSinceCheck = new long[0];
    private long uncompressedInGroup = 0L;
    private long largeRowBytesInGroup = 0L;
    private long bytesSinceLengthCheck = 0L;
    private long lengthAtGroupStart = 0L;
    private long forcedPageChecks = 0L;
    private long rowGroupsEnded = 0L;

    LayoutAppender(FileAppender<Record> delegate, Limits limits, int[] fixedWidths) {
      this.delegate = delegate;
      this.limits = limits;
      this.fixedWidths = fixedWidths;
      this.checkPages = limits.checksPages() && Hooks.canForcePageChecks();
      this.endRowGroups = limits.endsRowGroups() && Hooks.canEndRowGroups();
    }

    @Override
    public void add(Record record) {
      int columns = record.size();
      if (checkPages && columnBytesSinceCheck.length != columns) {
        columnBytesSinceCheck = Arrays.copyOf(columnBytesSinceCheck, columns);
      }

      // Parquet's own schedule: when this changes during delegate.add, Parquet checked page sizes itself.
      Object store = checkPages ? columnStore() : null;
      long nextCheck = store != null ? nextSizeCheck(store) : -1L;

      // the record matches the table schema unless the schema changed under an open file
      boolean typed = columns == fixedWidths.length;
      long rowBytes = 0L;
      boolean forceCheck = false;
      for (int i = 0; i < columns; i++) {
        Object value = record.get(i);
        if (value == null) {
          continue;
        }
        if (typed && fixedWidths[i] >= 0) {
          rowBytes += fixedWidths[i];
          continue;
        }
        long bytes = estimatedSize(value);
        rowBytes += bytes;
        if (checkPages && (columnBytesSinceCheck[i] += bytes) >= limits.pageCheckBytes) {
          forceCheck = true;
        }
      }
      if (forceCheck && store != null) {
        // Parquet checks page sizes in endRecord(), which delegate.add runs right after writing this row.
        forcePageCheck(store);
        Arrays.fill(columnBytesSinceCheck, 0L);
      }

      delegate.add(record);

      if (store != null && !forceCheck) {
        // Parquet checked page sizes itself after this row (it moved its next check), or Iceberg started a
        // new row group: count from here, so a forced check never cuts a page that Parquet's own schedule
        // would have sized. Rows that Parquet sizes well on its own keep exactly the pages they had without
        // this wrapper.
        Object after = columnStore();
        if (after != store || nextSizeCheck(store) != nextCheck) {
          Arrays.fill(columnBytesSinceCheck, 0L);
        }
      }

      if (!endRowGroups) {
        return;
      }
      uncompressedInGroup += rowBytes;
      if (limits.largeRowBytes > 0 && rowBytes >= limits.largeRowBytes) {
        largeRowBytesInGroup += rowBytes;
      }
      bytesSinceLengthCheck += rowBytes;

      boolean end = (limits.rowGroupMaxUncompressedBytes > 0 && uncompressedInGroup >= limits.rowGroupMaxUncompressedBytes)
          || (limits.rowGroupMaxLargeRowBytes > 0 && largeRowBytesInGroup >= limits.rowGroupMaxLargeRowBytes);
      if (!end && bytesSinceLengthCheck >= LENGTH_CHECK_BYTES) {
        // Compressed bytes never exceed raw bytes by more than encoding overhead, so checking every
        // LENGTH_CHECK_BYTES of raw input overshoots the compressed limit by at most about that much.
        bytesSinceLengthCheck = 0L;
        end = delegate.length() - lengthAtGroupStart >= limits.rowGroupMaxCompressedBytes;
      }
      if (end) {
        endRowGroup();
      }
    }

    /** The current row group's ColumnWriteStoreBase, or null before the first row group or for another store type. */
    private Object columnStore() {
      try {
        Object store = Hooks.WRITE_STORE.get(delegate);
        return store != null && Hooks.COLUMN_WRITE_STORE.isInstance(store) ? store : null;
      } catch (IllegalAccessException e) {
        throw new RuntimeException("failed to read the parquet column store", e);
      }
    }

    private static long nextSizeCheck(Object store) {
      try {
        return Hooks.NEXT_SIZE_CHECK.getLong(store);
      } catch (IllegalAccessException e) {
        throw new RuntimeException("failed to read the parquet page size check schedule", e);
      }
    }

    private void forcePageCheck(Object store) {
      try {
        Hooks.NEXT_SIZE_CHECK.setLong(store, 0L);
        forcedPageChecks++;
      } catch (IllegalAccessException e) {
        throw new RuntimeException("failed to schedule a parquet page size check", e);
      }
    }

    private void endRowGroup() {
      try {
        Hooks.FLUSH_ROW_GROUP.invoke(delegate, false);
      } catch (InvocationTargetException e) {
        Throwable cause = e.getCause();
        if (cause instanceof RuntimeException) {
          throw (RuntimeException) cause;
        }
        throw new RuntimeException("failed to end parquet row group", cause);
      } catch (IllegalAccessException e) {
        throw new RuntimeException("failed to end parquet row group", e);
      }
      rowGroupsEnded++;
      uncompressedInGroup = 0L;
      largeRowBytesInGroup = 0L;
      bytesSinceLengthCheck = 0L;
      // the new row group starts with empty pages
      Arrays.fill(columnBytesSinceCheck, 0L);
      lengthAtGroupStart = delegate.length();
    }

    long forcedPageChecks() {
      return forcedPageChecks;
    }

    long rowGroupsEnded() {
      return rowGroupsEnded;
    }

    @Override
    public Metrics metrics() {
      return delegate.metrics();
    }

    @Override
    public long length() {
      return delegate.length();
    }

    @Override
    public List<Long> splitOffsets() {
      return delegate.splitOffsets();
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
  }

  /** Raw size of a value: the bytes Parquet stores for it before encoding and compression. */
  static long estimatedSize(Object value) {
    if (value == null) {
      return 0L;
    }
    // exact-class checks first: they are cheaper than the interface checks below
    if (value instanceof String) {
      return utf8Length((String) value) + 4L;
    }
    if (value instanceof Long || value instanceof Double) {
      return 8L;
    }
    if (value instanceof CharSequence) {
      return utf8Length((CharSequence) value) + 4L;
    }
    if (value instanceof ByteBuffer) {
      return ((ByteBuffer) value).remaining() + 4L;
    }
    if (value instanceof byte[]) {
      return ((byte[]) value).length + 4L;
    }
    if (value instanceof Integer || value instanceof Float) {
      return 4L;
    }
    if (value instanceof Boolean) {
      return 1L;
    }
    if (value instanceof Record) {
      Record record = (Record) value;
      long size = 0L;
      for (int i = 0; i < record.size(); i++) {
        size += estimatedSize(record.get(i));
      }
      return size;
    }
    if (value instanceof List) {
      long size = 0L;
      for (Object element : (List<?>) value) {
        size += estimatedSize(element);
      }
      return size;
    }
    if (value instanceof Map) {
      long size = 0L;
      for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
        size += estimatedSize(entry.getKey()) + estimatedSize(entry.getValue());
      }
      return size;
    }
    // long, double, timestamps, dates, times, decimals, UUIDs: 8 to 16 bytes
    return 8L;
  }

  // Strings up to this many chars count one byte per char: exact for ASCII, at most 3x low otherwise.
  static final int SHORT_STRING_CHARS = 4096;
  // Longer strings: exact UTF-8 bytes of a few evenly spaced windows, scaled to the whole string.
  private static final int SAMPLE_WINDOWS = 8;
  private static final int SAMPLE_WINDOW_CHARS = 256;

  /**
   * UTF-8 bytes of a string, estimated in constant time. Counting every char costs about as much as
   * Parquet's own encoding of short strings (about 10% of the write in tests), so short strings
   * count their chars and long ones are sampled. The page check budget tolerates the error on short
   * values; the row-group limits are driven by long values, where the sample is close to exact.
   */
  static long utf8Length(CharSequence chars) {
    int n = chars.length();
    if (n <= SHORT_STRING_CHARS) {
      return n;
    }
    long sampledBytes = 0L;
    long sampledChars = 0L;
    for (int w = 0; w < SAMPLE_WINDOWS; w++) {
      int start = (int) ((long) (n - SAMPLE_WINDOW_CHARS) * w / (SAMPLE_WINDOWS - 1));
      sampledBytes += utf8Length(chars, start, start + SAMPLE_WINDOW_CHARS);
      sampledChars += SAMPLE_WINDOW_CHARS;
    }
    return n * sampledBytes / sampledChars;
  }

  /** Exact UTF-8 bytes of chars[from, to). */
  static long utf8Length(CharSequence chars, int from, int to) {
    long length = 0L;
    for (int i = from, n = to; i < n; i++) {
      char c = chars.charAt(i);
      if (c < 0x80) {
        length += 1;
      } else if (c < 0x800) {
        length += 2;
      } else if (Character.isHighSurrogate(c) && i + 1 < n && Character.isLowSurrogate(chars.charAt(i + 1))) {
        length += 4;
        i++;
      } else {
        length += 3;
      }
    }
    return length;
  }
}

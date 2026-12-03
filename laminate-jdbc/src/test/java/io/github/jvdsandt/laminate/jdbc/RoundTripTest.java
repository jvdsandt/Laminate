package io.github.jvdsandt.laminate.jdbc;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import io.github.jvdsandt.laminate.jdbc.mappings.LaminateGroupMapping;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Writes ResultSets to Parquet and reads the files back with parquet's own reader,
 * verifying schema, values, nulls, codecs, row groups and footer metadata.
 */
class RoundTripTest {

	@TempDir
	Path tempDir;

	private DatabaseHelper db;

	@BeforeEach
	void setUp() throws SQLException {
		db = new DatabaseHelper();
		try (Statement st = db.createStatement()) {
			st.execute("DROP ALL OBJECTS");
		}
	}

	@AfterEach
	void tearDown() throws SQLException {
		db.close();
	}

	private void createAllTypesTable() throws SQLException {
		try (Statement st = db.createStatement()) {
			st.execute("""
					CREATE TABLE all_types (
						id INT NOT NULL,
						small_val SMALLINT,
						big_val BIGINT,
						dec_small DECIMAL(7, 2),
						dec_large DECIMAL(15, 4),
						dbl DOUBLE PRECISION,
						flag BOOLEAN,
						name VARCHAR(100),
						notes CLOB,
						born DATE,
						created TIMESTAMP)
					""");
			st.execute("""
					INSERT INTO all_types VALUES
					(1, 12, 9000000000, 12345.67, 12345678901.2345, 3.14159, TRUE, 'Alice', 'long text', DATE '2024-02-29', TIMESTAMP '2024-02-29 13:45:30.123'),
					(2, -5, -1, -0.01, -0.0001, -2.5E10, FALSE, 'Zoë 日本語 🚀', '', DATE '1970-01-01', TIMESTAMP '1970-01-01 00:00:00'),
					(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
					""");
		}
	}

	@Test
	void all_types_schema_matches_expected_parquet_types() throws Exception {
		createAllTypesTable();
		Path file = tempDir.resolve("all.parquet");
		try (Statement st = db.createStatement(); ResultSet rs = st.executeQuery("SELECT * FROM all_types ORDER BY id")) {
			Laminate.write(rs, file);
		}

		MessageType schema = readFooter(file).getFileMetaData().getSchema();
		assertColumn(schema, "id", PrimitiveTypeName.INT32, null, Type.Repetition.REQUIRED);
		assertColumn(schema, "small_val", PrimitiveTypeName.INT32, null, Type.Repetition.OPTIONAL);
		assertColumn(schema, "big_val", PrimitiveTypeName.INT64, null, Type.Repetition.OPTIONAL);
		assertColumn(schema, "dec_small", PrimitiveTypeName.INT32, LogicalTypeAnnotation.decimalType(2, 7), Type.Repetition.OPTIONAL);
		assertColumn(schema, "dec_large", PrimitiveTypeName.INT64, LogicalTypeAnnotation.decimalType(4, 15), Type.Repetition.OPTIONAL);
		assertColumn(schema, "dbl", PrimitiveTypeName.DOUBLE, null, Type.Repetition.OPTIONAL);
		assertColumn(schema, "flag", PrimitiveTypeName.BOOLEAN, null, Type.Repetition.OPTIONAL);
		assertColumn(schema, "name", PrimitiveTypeName.BINARY, LogicalTypeAnnotation.stringType(), Type.Repetition.OPTIONAL);
		assertColumn(schema, "notes", PrimitiveTypeName.BINARY, LogicalTypeAnnotation.stringType(), Type.Repetition.OPTIONAL);
		assertColumn(schema, "born", PrimitiveTypeName.INT32, LogicalTypeAnnotation.dateType(), Type.Repetition.OPTIONAL);
		assertColumn(schema, "created", PrimitiveTypeName.INT64,
				LogicalTypeAnnotation.timestampType(false, LogicalTypeAnnotation.TimeUnit.MILLIS), Type.Repetition.OPTIONAL);
	}

	@Test
	void all_types_values_round_trip() throws Exception {
		createAllTypesTable();
		Path file = tempDir.resolve("all.parquet");
		try (Statement st = db.createStatement(); ResultSet rs = st.executeQuery("SELECT * FROM all_types ORDER BY id")) {
			Laminate.write(rs, file);
		}

		List<Group> rows = readAll(file);
		assertEquals(3, rows.size());

		Group r1 = rows.get(0);
		assertEquals(1, r1.getInteger("id", 0));
		assertEquals(12, r1.getInteger("small_val", 0));
		assertEquals(9_000_000_000L, r1.getLong("big_val", 0));
		assertEquals(new BigDecimal("12345.67"), BigDecimal.valueOf(r1.getInteger("dec_small", 0), 2));
		assertEquals(new BigDecimal("12345678901.2345"), BigDecimal.valueOf(r1.getLong("dec_large", 0), 4));
		assertEquals(3.14159, r1.getDouble("dbl", 0));
		assertTrue(r1.getBoolean("flag", 0));
		assertEquals("Alice", r1.getString("name", 0));
		assertEquals("long text", r1.getString("notes", 0));
		assertEquals(LocalDate.of(2024, 2, 29).toEpochDay(), r1.getInteger("born", 0));
		assertEquals(java.sql.Timestamp.valueOf(LocalDateTime.of(2024, 2, 29, 13, 45, 30, 123_000_000)).getTime(),
				r1.getLong("created", 0));

		Group r2 = rows.get(1);
		assertEquals(-5, r2.getInteger("small_val", 0));
		assertEquals(new BigDecimal("-0.01"), BigDecimal.valueOf(r2.getInteger("dec_small", 0), 2));
		assertEquals(new BigDecimal("-0.0001"), BigDecimal.valueOf(r2.getLong("dec_large", 0), 4));
		assertEquals(-2.5E10, r2.getDouble("dbl", 0));
		assertEquals(false, r2.getBoolean("flag", 0));
		assertEquals("Zoë 日本語 🚀", r2.getString("name", 0));
		assertEquals("", r2.getString("notes", 0));
		assertEquals(0, r2.getInteger("born", 0));

		Group r3 = rows.get(2);
		assertEquals(3, r3.getInteger("id", 0));
		for (String col : List.of("small_val", "big_val", "dec_small", "dec_large", "dbl", "flag", "name", "notes", "born", "created")) {
			assertEquals(0, r3.getFieldRepetitionCount(col), "expected null for " + col);
		}
	}

	@ParameterizedTest
	@EnumSource(value = CompressionCodecName.class, names = {"UNCOMPRESSED", "SNAPPY", "GZIP", "ZSTD"})
	void compression_codecs_round_trip(CompressionCodecName codec) throws Exception {
		createAllTypesTable();
		Path file = tempDir.resolve("codec-" + codec + ".parquet");
		try (Statement st = db.createStatement(); ResultSet rs = st.executeQuery("SELECT * FROM all_types ORDER BY id")) {
			LaminateGroupMapping mapping = Laminate.mappingBuilder(rs).build();
			try (ParquetWriter<ResultSet> writer = new LaminateParquetWriterBuilder(file, mapping)
					.withCompressionCodec(codec)
					.withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
					.build()) {
				Laminate.write(rs, writer);
			}
		}

		ParquetMetadata footer = readFooter(file);
		footer.getBlocks().forEach(b -> b.getColumns().forEach(c -> assertEquals(codec, c.getCodec())));
		List<Group> rows = readAll(file);
		assertEquals(3, rows.size());
		assertEquals("Zoë 日本語 🚀", rows.get(1).getString("name", 0));
	}

	@Test
	void many_rows_across_multiple_row_groups() throws Exception {
		int rowCount = 50_000;
		try (Statement st = db.createStatement()) {
			st.execute("CREATE TABLE big (id BIGINT NOT NULL, label VARCHAR(50), amount DECIMAL(10, 2))");
		}
		try (PreparedStatement ps = db.getConnection().prepareStatement("INSERT INTO big VALUES (?, ?, ?)")) {
			for (int i = 0; i < rowCount; i++) {
				ps.setLong(1, i);
				ps.setString(2, i % 7 == 0 ? null : "label-" + (i % 100));
				ps.setBigDecimal(3, BigDecimal.valueOf(i, 2));
				ps.addBatch();
			}
			ps.executeBatch();
		}

		Path file = tempDir.resolve("big.parquet");
		try (Statement st = db.createStatement(); ResultSet rs = st.executeQuery("SELECT * FROM big ORDER BY id")) {
			LaminateGroupMapping mapping = Laminate.mappingBuilder(rs).build();
			try (ParquetWriter<ResultSet> writer = new LaminateParquetWriterBuilder(file, mapping)
					.withRowGroupSize(64 * 1024L)
					.withPageSize(8 * 1024)
					.withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
					.build()) {
				Laminate.write(rs, writer);
			}
		}

		ParquetMetadata footer = readFooter(file);
		assertTrue(footer.getBlocks().size() > 1, "expected multiple row groups, got " + footer.getBlocks().size());
		assertEquals(rowCount, footer.getBlocks().stream().mapToLong(b -> b.getRowCount()).sum());

		List<Group> rows = readAll(file);
		assertEquals(rowCount, rows.size());
		for (int i = 0; i < rowCount; i++) {
			Group g = rows.get(i);
			assertEquals(i, g.getLong("id", 0));
			assertEquals(i, g.getLong("amount", 0)); // DECIMAL(10,2): precision > 9 so stored as INT64
			if (i % 7 == 0) {
				assertEquals(0, g.getFieldRepetitionCount("label"));
			} else {
				assertEquals("label-" + (i % 100), g.getString("label", 0));
			}
		}
	}

	@Test
	void extra_metadata_is_written_to_footer() throws Exception {
		db.createUsersTable();
		Path file = tempDir.resolve("meta.parquet");
		try (Statement st = db.createStatement(); ResultSet rs = st.executeQuery("SELECT * FROM users")) {
			LaminateGroupMapping mapping = Laminate.mappingBuilder(rs).withMessageTypeName("Users").build();
			try (ParquetWriter<ResultSet> writer = new LaminateParquetWriterBuilder(file, mapping)
					.withExtraMetaData("source", "h2")
					.withExtraMetaData(Map.of("owner", "laminate"))
					.withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
					.build()) {
				Laminate.write(rs, writer);
			}
		}

		var fileMeta = readFooter(file).getFileMetaData();
		assertEquals("h2", fileMeta.getKeyValueMetaData().get("source"));
		assertEquals("laminate", fileMeta.getKeyValueMetaData().get("owner"));
		assertEquals("Users", fileMeta.getSchema().getName());
		assertEquals(5, readAll(file).size());
	}

	@Test
	void empty_result_set_produces_readable_file() throws Exception {
		db.createUsersTable();
		Path file = tempDir.resolve("empty.parquet");
		try (Statement st = db.createStatement(); ResultSet rs = st.executeQuery("SELECT * FROM users WHERE id < 0")) {
			Laminate.write(rs, file);
		}
		assertEquals(2, readFooter(file).getFileMetaData().getSchema().getFieldCount());
		assertEquals(0, readAll(file).size());
	}

	// --- helpers ---

	private static void assertColumn(MessageType schema, String name, PrimitiveTypeName primitive,
	                                 LogicalTypeAnnotation logical, Type.Repetition repetition) {
		Type field = schema.getType(name);
		assertEquals(primitive, field.asPrimitiveType().getPrimitiveTypeName(), name + " primitive type");
		assertEquals(logical, field.getLogicalTypeAnnotation(), name + " logical type");
		assertEquals(repetition, field.getRepetition(), name + " repetition");
	}

	private static ParquetMetadata readFooter(Path file) throws IOException {
		try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file))) {
			return reader.getFooter();
		}
	}

	private static List<Group> readAll(Path file) throws IOException {
		List<Group> result = new ArrayList<>();
		try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file))) {
			MessageType schema = reader.getFooter().getFileMetaData().getSchema();
			var columnIO = new ColumnIOFactory().getColumnIO(schema);
			PageReadStore pages;
			while ((pages = reader.readNextRowGroup()) != null) {
				RecordReader<Group> rr = columnIO.getRecordReader(pages, new GroupRecordConverter(schema));
				for (long i = 0; i < pages.getRowCount(); i++) {
					result.add(rr.read());
				}
			}
		}
		return result;
	}
}

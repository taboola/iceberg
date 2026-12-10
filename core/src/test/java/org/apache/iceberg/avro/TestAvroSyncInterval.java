/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.avro;

import static org.apache.iceberg.TableProperties.AVRO_COMPRESSION;
import static org.apache.iceberg.TableProperties.AVRO_SYNC_INTERVAL_BYTES;
import static org.apache.iceberg.TableProperties.AVRO_SYNC_INTERVAL_BYTES_DEFAULT;
import static org.apache.iceberg.TableProperties.DELETE_AVRO_SYNC_INTERVAL_BYTES;
import static org.apache.iceberg.avro.AvroTestHelpers.readBlockRecordCounts;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.avro.file.DataFileConstants;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.avro.DataWriter;
import org.apache.iceberg.data.avro.PlannedDataReader;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestAvroSyncInterval {
  private static final Schema SCHEMA =
      new Schema(
          NestedField.required(1, "id", Types.LongType.get()),
          NestedField.required(2, "data", Types.BinaryType.get()));

  private static final int RECORD_BYTES = 40_000;
  private static final int LARGE_SYNC_INTERVAL = 256 * 1024;
  private static final int MAX_SYNC_INTERVAL = 1 << 30;

  // a block ends with the record that fills it up to the sync interval
  private static final long DEFAULT_BLOCK_RECORDS =
      AVRO_SYNC_INTERVAL_BYTES_DEFAULT / RECORD_BYTES + 1;
  private static final long LARGE_BLOCK_RECORDS = LARGE_SYNC_INTERVAL / RECORD_BYTES + 1;

  // a multiple of both, so that every block is full
  private static final int NUM_RECORDS = (int) (2 * DEFAULT_BLOCK_RECORDS * LARGE_BLOCK_RECORDS);

  private static final Map<String, String> LARGE_SYNC_INTERVAL_CONFIG =
      ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, String.valueOf(LARGE_SYNC_INTERVAL));

  @TempDir private Path temp;

  private List<Record> records;

  @BeforeEach
  void createRecords() {
    Random random = new Random(42);
    GenericRecord record = GenericRecord.create(SCHEMA);

    this.records = Lists.newArrayListWithCapacity(NUM_RECORDS);
    for (long id = 0; id < NUM_RECORDS; id += 1) {
      byte[] data = new byte[RECORD_BYTES];
      random.nextBytes(data);
      records.add(record.copy("id", id, "data", ByteBuffer.wrap(data)));
    }
  }

  @Test
  void defaultSyncInterval() throws IOException {
    assertThat(AVRO_SYNC_INTERVAL_BYTES_DEFAULT)
        .as("Default should be the Avro default")
        .isEqualTo(DataFileConstants.DEFAULT_SYNC_INTERVAL);

    assertBlockRecords(ImmutableMap.of(), DEFAULT_BLOCK_RECORDS, DEFAULT_BLOCK_RECORDS);
  }

  @Test
  void syncInterval() throws IOException {
    assertBlockRecords(LARGE_SYNC_INTERVAL_CONFIG, LARGE_BLOCK_RECORDS, LARGE_BLOCK_RECORDS);
  }

  @Test
  void deleteSyncInterval() throws IOException {
    assertBlockRecords(
        ImmutableMap.of(DELETE_AVRO_SYNC_INTERVAL_BYTES, String.valueOf(LARGE_SYNC_INTERVAL)),
        DEFAULT_BLOCK_RECORDS,
        LARGE_BLOCK_RECORDS);

    assertBlockRecords(
        ImmutableMap.of(
            AVRO_SYNC_INTERVAL_BYTES,
            String.valueOf(LARGE_SYNC_INTERVAL),
            DELETE_AVRO_SYNC_INTERVAL_BYTES,
            String.valueOf(AVRO_SYNC_INTERVAL_BYTES_DEFAULT)),
        LARGE_BLOCK_RECORDS,
        DEFAULT_BLOCK_RECORDS);
  }

  @Test
  void splitsOfLargeBlocks() throws IOException {
    InputFile file = writeData(LARGE_SYNC_INTERVAL_CONFIG);

    // one split fewer than the file has blocks, so that splits start and end inside blocks
    long numSplits = NUM_RECORDS / LARGE_BLOCK_RECORDS - 1;
    long splitSize = file.getLength() / numSplits + 1;
    List<Record> actual = Lists.newArrayList();
    for (long start = 0; start < file.getLength(); start += splitSize) {
      try (AvroIterable<Record> reader =
          Avro.read(file)
              .project(SCHEMA)
              .createResolvingReader(PlannedDataReader::create)
              .split(start, splitSize)
              .build()) {
        reader.forEach(actual::add);
      }
    }

    assertThat(actual).as("Each record should be read by exactly one split").isEqualTo(records);
  }

  @Test
  void blockBufferIsNotAllocatedUpFront() throws IOException {
    // a writer that allocated its block buffer for the sync interval up front would hold about
    // 1 GB, so this opens more writers than the heap could hold that way
    int numWriters = (int) (Runtime.getRuntime().maxMemory() / MAX_SYNC_INTERVAL) + 2;
    Map<String, String> config =
        ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, String.valueOf(MAX_SYNC_INTERVAL));

    List<OutputFile> files = Lists.newArrayList();
    List<FileAppender<Record>> writers = Lists.newArrayList();
    try {
      for (int i = 0; i < numWriters; i += 1) {
        OutputFile file = newOutputFile("max-sync-interval-" + i + ".avro");
        files.add(file);
        writers.add(newDataWriter(file, config));
      }

      for (FileAppender<Record> writer : writers) {
        writer.add(records.get(0));
      }
    } finally {
      for (FileAppender<Record> writer : writers) {
        writer.close();
      }
    }

    assertThat(files)
        .allSatisfy(
            file -> assertThat(readBlockRecordCounts(file.toInputFile())).containsExactly(1L));
  }

  @Test
  void invalidSyncInterval() {
    OutputFile file = newOutputFile("invalid.avro");

    assertThatThrownBy(() -> newDataWriter(file, ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, "31")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid sync interval: 31 (must be between 32 and 1073741824 bytes)");

    assertThatThrownBy(
            () -> newDataWriter(file, ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, "1073741825")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid sync interval: 1073741825 (must be between 32 and 1073741824 bytes)");

    assertThatThrownBy(() -> newDataWriter(file, ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, "4m")))
        .isInstanceOf(NumberFormatException.class)
        .hasMessageContaining("4m");

    assertThatThrownBy(
            () ->
                newDeleteWriteBuilder(file, ImmutableMap.of(DELETE_AVRO_SYNC_INTERVAL_BYTES, "31"))
                    .buildPositionWriter())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid sync interval: 31 (must be between 32 and 1073741824 bytes)");

    assertThat(temp).as("Should fail before the file is created").isEmptyDirectory();
  }

  private void assertBlockRecords(
      Map<String, String> config, long dataBlockRecords, long deleteBlockRecords)
      throws IOException {
    assertThat(readBlockRecordCounts(writeData(config)))
        .as("Records per block of a data file")
        .containsOnly(dataBlockRecords);
    assertThat(readBlockRecordCounts(writeEqualityDeletes(config)))
        .as("Records per block of an equality delete file")
        .containsOnly(deleteBlockRecords);
    assertThat(readBlockRecordCounts(writePositionDeletes(config)))
        .as("Records per block of a position delete file")
        .containsOnly(deleteBlockRecords);
  }

  private InputFile writeData(Map<String, String> config) throws IOException {
    OutputFile file = newOutputFile("data.avro");
    try (FileAppender<Record> writer = newDataWriter(file, config)) {
      writer.addAll(records);
    }

    return file.toInputFile();
  }

  private InputFile writeEqualityDeletes(Map<String, String> config) throws IOException {
    OutputFile file = newOutputFile("equality-deletes.avro");
    try (EqualityDeleteWriter<Record> writer =
        newDeleteWriteBuilder(file, config)
            .createWriterFunc(DataWriter::create)
            .rowSchema(SCHEMA)
            .equalityFieldIds(1)
            .buildEqualityWriter()) {
      writer.write(records);
    }

    return file.toInputFile();
  }

  private InputFile writePositionDeletes(Map<String, String> config) throws IOException {
    OutputFile file = newOutputFile("position-deletes.avro");
    // a path as long as the data of a record, so that blocks hold as many deletes as records
    String path = "x".repeat(RECORD_BYTES);
    PositionDelete<Void> positionDelete = PositionDelete.create();
    try (PositionDeleteWriter<Void> writer =
        newDeleteWriteBuilder(file, config).buildPositionWriter()) {
      for (int pos = 0; pos < NUM_RECORDS; pos += 1) {
        writer.write(positionDelete.set(path, pos));
      }
    }

    return file.toInputFile();
  }

  private OutputFile newOutputFile(String name) {
    return Files.localOutput(temp.resolve(name).toFile());
  }

  private static FileAppender<Record> newDataWriter(OutputFile file, Map<String, String> config)
      throws IOException {
    return Avro.write(file)
        .schema(SCHEMA)
        .createWriterFunc(DataWriter::create)
        .set(AVRO_COMPRESSION, "uncompressed")
        .setAll(config)
        .overwrite()
        .build();
  }

  private static Avro.DeleteWriteBuilder newDeleteWriteBuilder(
      OutputFile file, Map<String, String> config) {
    return Avro.writeDeletes(file)
        .withSpec(PartitionSpec.unpartitioned())
        .set(AVRO_COMPRESSION, "uncompressed")
        .setAll(config)
        .overwrite();
  }
}

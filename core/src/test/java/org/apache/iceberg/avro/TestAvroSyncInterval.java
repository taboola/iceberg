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
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.avro.file.DataFileConstants;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.generic.GenericDatumReader;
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
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestAvroSyncInterval {
  private static final Schema SCHEMA =
      new Schema(
          NestedField.required(1, "id", Types.LongType.get()),
          NestedField.required(2, "data", Types.BinaryType.get()));

  private static final int RECORD_BYTES = 40_000;
  private static final int NUM_RECORDS = 500;
  private static final int LARGE_SYNC_INTERVAL = 4 * 1024 * 1024;
  private static final int MAX_SYNC_INTERVAL = 1 << 30;

  // a block is written once it holds the sync interval: two records by default
  private static final int DEFAULT_BLOCKS = NUM_RECORDS / 2;
  private static final int LARGE_BLOCKS =
      (int) Math.ceil((double) NUM_RECORDS / (LARGE_SYNC_INTERVAL / RECORD_BYTES + 1));

  private static final Map<String, String> LARGE_SYNC_INTERVAL_CONFIG =
      ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, String.valueOf(LARGE_SYNC_INTERVAL));

  @TempDir private Path temp;

  private List<Record> records;

  @BeforeEach
  public void createRecords() {
    Random random = new Random(42);
    GenericRecord record = GenericRecord.create(SCHEMA);

    this.records = Lists.newArrayListWithCapacity(NUM_RECORDS);
    for (long id = 0; id < NUM_RECORDS; id += 1) {
      byte[] data = new byte[RECORD_BYTES];
      random.nextBytes(data);
      records.add(record.copy(ImmutableMap.of("id", id, "data", ByteBuffer.wrap(data))));
    }
  }

  @Test
  public void defaultSyncInterval() throws IOException {
    assertThat(AVRO_SYNC_INTERVAL_BYTES_DEFAULT)
        .as("Default should be the Avro default")
        .isEqualTo(DataFileConstants.DEFAULT_SYNC_INTERVAL);

    File file = writeData(ImmutableMap.of());

    assertThat(blockCount(file)).isEqualTo(DEFAULT_BLOCKS);
  }

  @Test
  public void largerSyncInterval() throws IOException {
    File file = writeData(LARGE_SYNC_INTERVAL_CONFIG);

    assertThat(blockCount(file)).isEqualTo(LARGE_BLOCKS);

    List<Record> actual;
    try (AvroIterable<Record> reader =
        Avro.read(Files.localInput(file))
            .project(SCHEMA)
            .createResolvingReader(PlannedDataReader::create)
            .build()) {
      actual = Lists.newArrayList(reader);
    }

    assertThat(actual).isEqualTo(records);
  }

  @Test
  public void splitsOfLargeBlocks() throws IOException {
    File file = writeData(LARGE_SYNC_INTERVAL_CONFIG);

    // 3 splits over 5 blocks, so some splits start and end inside a block
    long splitSize = file.length() / 3 + 1;
    List<Long> ids = Lists.newArrayList();
    for (long start = 0; start < file.length(); start += splitSize) {
      try (AvroIterable<Record> reader =
          Avro.read(Files.localInput(file))
              .project(SCHEMA)
              .createResolvingReader(PlannedDataReader::create)
              .split(start, splitSize)
              .build()) {
        reader.forEach(record -> ids.add((Long) record.getField("id")));
      }
    }

    assertThat(ids)
        .as("Each record should be read by exactly one split")
        .containsExactlyElementsOf(Lists.transform(records, r -> (Long) r.getField("id")));
  }

  @Test
  public void blockBufferIsNotAllocatedUpFront() throws IOException {
    // a writer that allocated its block buffer for the sync interval up front would hold about
    // 1 GB, so this opens more writers than the heap could hold that way
    int numWriters = (int) (Runtime.getRuntime().maxMemory() / MAX_SYNC_INTERVAL) + 2;
    Map<String, String> config =
        ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, String.valueOf(MAX_SYNC_INTERVAL));

    List<File> files = Lists.newArrayList();
    List<FileAppender<Record>> writers = Lists.newArrayList();
    try {
      for (int i = 0; i < numWriters; i += 1) {
        File file = temp.resolve("max-sync-interval-" + i + ".avro").toFile();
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

    assertThat(files).allSatisfy(file -> assertThat(blockCount(file)).isEqualTo(1));
  }

  @Test
  public void deleteFilesUseDataSyncInterval() throws IOException {
    assertThat(blockCount(writeEqualityDeletes(LARGE_SYNC_INTERVAL_CONFIG)))
        .isEqualTo(LARGE_BLOCKS);
    assertThat(blockCount(writePositionDeletes(LARGE_SYNC_INTERVAL_CONFIG)))
        .isEqualTo(LARGE_BLOCKS);
  }

  @Test
  public void deleteSyncInterval() throws IOException {
    Map<String, String> config =
        ImmutableMap.of(
            AVRO_SYNC_INTERVAL_BYTES,
            String.valueOf(AVRO_SYNC_INTERVAL_BYTES_DEFAULT),
            DELETE_AVRO_SYNC_INTERVAL_BYTES,
            String.valueOf(LARGE_SYNC_INTERVAL));

    assertThat(blockCount(writeEqualityDeletes(config))).isEqualTo(LARGE_BLOCKS);
    assertThat(blockCount(writePositionDeletes(config))).isEqualTo(LARGE_BLOCKS);
    assertThat(blockCount(writeData(config)))
        .as("Data files should not use the delete file sync interval")
        .isEqualTo(DEFAULT_BLOCKS);

    Map<String, String> inverseConfig =
        ImmutableMap.of(
            AVRO_SYNC_INTERVAL_BYTES,
            String.valueOf(LARGE_SYNC_INTERVAL),
            DELETE_AVRO_SYNC_INTERVAL_BYTES,
            String.valueOf(AVRO_SYNC_INTERVAL_BYTES_DEFAULT));

    assertThat(blockCount(writeEqualityDeletes(inverseConfig))).isEqualTo(DEFAULT_BLOCKS);
    assertThat(blockCount(writePositionDeletes(inverseConfig))).isEqualTo(DEFAULT_BLOCKS);
    assertThat(blockCount(writeData(inverseConfig))).isEqualTo(LARGE_BLOCKS);
  }

  @Test
  public void invalidSyncInterval() {
    File file = temp.resolve("invalid.avro").toFile();

    assertThatThrownBy(() -> newDataWriter(file, ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, "31")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid sync interval: 31 (must be between 32 and 1073741824 bytes)");

    assertThatThrownBy(
            () ->
                newDataWriter(
                    file,
                    ImmutableMap.of(
                        AVRO_SYNC_INTERVAL_BYTES, String.valueOf(MAX_SYNC_INTERVAL + 1L))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid sync interval: 1073741825 (must be between 32 and 1073741824 bytes)");

    assertThatThrownBy(() -> newDataWriter(file, ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, "4m")))
        .isInstanceOf(NumberFormatException.class)
        .hasMessageContaining("4m");

    assertThatThrownBy(
            () ->
                Avro.writeDeletes(Files.localOutput(file))
                    .createWriterFunc(DataWriter::create)
                    .rowSchema(SCHEMA)
                    .withSpec(PartitionSpec.unpartitioned())
                    .equalityFieldIds(1)
                    .set(DELETE_AVRO_SYNC_INTERVAL_BYTES, "31")
                    .buildEqualityWriter())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid sync interval: 31 (must be between 32 and 1073741824 bytes)");

    assertThat(file).as("Should fail before the file is created").doesNotExist();
  }

  private File writeData(Map<String, String> config) throws IOException {
    File file = temp.resolve("data.avro").toFile();
    try (FileAppender<Record> writer = newDataWriter(file, config)) {
      writer.addAll(records);
    }

    return file;
  }

  private FileAppender<Record> newDataWriter(File file, Map<String, String> config)
      throws IOException {
    return Avro.write(Files.localOutput(file))
        .schema(SCHEMA)
        .createWriterFunc(DataWriter::create)
        .set(AVRO_COMPRESSION, "uncompressed")
        .setAll(config)
        .overwrite()
        .build();
  }

  private File writeEqualityDeletes(Map<String, String> config) throws IOException {
    File file = temp.resolve("equality-deletes.avro").toFile();
    EqualityDeleteWriter<Record> writer =
        Avro.writeDeletes(Files.localOutput(file))
            .createWriterFunc(DataWriter::create)
            .overwrite()
            .rowSchema(SCHEMA)
            .withSpec(PartitionSpec.unpartitioned())
            .equalityFieldIds(1)
            .set(AVRO_COMPRESSION, "uncompressed")
            .setAll(config)
            .buildEqualityWriter();

    try (writer) {
      writer.write(records);
    }

    return file;
  }

  private File writePositionDeletes(Map<String, String> config) throws IOException {
    File file = temp.resolve("position-deletes.avro").toFile();
    PositionDeleteWriter<Record> writer =
        Avro.writeDeletes(Files.localOutput(file))
            .createWriterFunc(DataWriter::create)
            .overwrite()
            .rowSchema(SCHEMA)
            .withSpec(PartitionSpec.unpartitioned())
            .set(AVRO_COMPRESSION, "uncompressed")
            .setAll(config)
            .buildPositionWriter();

    PositionDelete<Record> positionDelete = PositionDelete.create();
    try (writer) {
      for (int pos = 0; pos < records.size(); pos += 1) {
        writer.write(positionDelete.set("file.avro", pos, records.get(pos)));
      }
    }

    return file;
  }

  private static int blockCount(File file) throws IOException {
    int blocks = 0;
    try (DataFileReader<Object> reader = new DataFileReader<>(file, new GenericDatumReader<>())) {
      while (reader.hasNext()) {
        reader.nextBlock();
        blocks += 1;
      }
    }

    return blocks;
  }
}

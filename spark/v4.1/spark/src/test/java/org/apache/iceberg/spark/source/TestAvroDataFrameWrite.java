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
package org.apache.iceberg.spark.source;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.apache.avro.file.DataFileReader;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestAvroDataFrameWrite extends DataFrameWriteTestBase {
  @TempDir private Path temp;

  @Override
  protected boolean supportsVariant() {
    return true;
  }

  @Override
  protected void configureTable(Table table) {
    table
        .updateProperties()
        .set(TableProperties.DEFAULT_FILE_FORMAT, FileFormat.AVRO.toString())
        .commit();
  }

  @Test
  public void testSyncInterval() throws IOException {
    Schema schema =
        new Schema(
            required(1, "id", Types.LongType.get()), required(2, "data", Types.StringType.get()));

    File location = temp.resolve("table_location").toFile();
    Table table =
        new HadoopTables(spark.sessionState().newHadoopConf())
            .create(schema, PartitionSpec.unpartitioned(), location.toString());
    configureTable(table);

    // each record is a little over 20,000 bytes when written
    String data = "x".repeat(20_000);
    GenericRecord record = GenericRecord.create(table.schema());
    List<Record> records = Lists.newArrayList();
    for (long id = 0; id < 400; id += 1) {
      records.add(record.copy(ImmutableMap.of("id", id, "data", data)));
    }

    writeRecords(table, records);

    // a block is written once it holds the sync interval, 64,000 bytes by default
    assertThat(recordsPerFullBlock(table)).containsOnly(4L);

    table.updateProperties().set(TableProperties.AVRO_SYNC_INTERVAL_BYTES, "1048576").commit();

    writeRecords(table, records);

    assertThat(recordsPerFullBlock(table)).containsOnly(53L);
  }

  // the record counts of all blocks but the last one of each data file added by the last write
  private List<Long> recordsPerFullBlock(Table table) throws IOException {
    List<Long> counts = Lists.newArrayList();
    for (DataFile dataFile : SnapshotChanges.builderFor(table).build().addedDataFiles()) {
      File file = new File(dataFile.location().replaceFirst("^file:", ""));
      try (DataFileReader<Object> reader = new DataFileReader<>(file, new GenericDatumReader<>())) {
        List<Long> fileCounts = Lists.newArrayList();
        while (reader.hasNext()) {
          fileCounts.add(reader.getBlockCount());
          reader.nextBlock();
        }

        counts.addAll(fileCounts.subList(0, fileCounts.size() - 1));
      }
    }

    return counts;
  }
}

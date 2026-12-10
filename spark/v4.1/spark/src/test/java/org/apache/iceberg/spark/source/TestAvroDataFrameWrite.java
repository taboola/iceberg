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

import java.io.IOException;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.avro.AvroTestHelpers;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestAvroDataFrameWrite extends DataFrameWriteTestBase {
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
  void syncInterval(@TempDir Path location) throws IOException {
    Table table =
        new HadoopTables(spark.sessionState().newHadoopConf())
            .create(
                new Schema(required(1, "data", Types.StringType.get())),
                PartitionSpec.unpartitioned(),
                location.toString());
    configureTable(table);

    int recordBytes = 20_000;
    int largeSyncInterval = 256 * 1024;
    Record record = GenericRecord.create(table.schema()).copy("data", "x".repeat(recordBytes));
    List<Record> records = Collections.nCopies(120, record);

    writeRecords(table, records);

    // a block ends with the record that fills it up to the sync interval
    assertThat(recordsPerFullBlock(table))
        .containsOnly(TableProperties.AVRO_SYNC_INTERVAL_BYTES_DEFAULT / recordBytes + 1L);

    table
        .updateProperties()
        .set(TableProperties.AVRO_SYNC_INTERVAL_BYTES, String.valueOf(largeSyncInterval))
        .commit();

    writeRecords(table, records);

    assertThat(recordsPerFullBlock(table)).containsOnly(largeSyncInterval / recordBytes + 1L);
  }

  // the record counts of all blocks but the last one of each data file added by the last write
  private static List<Long> recordsPerFullBlock(Table table) throws IOException {
    List<Long> counts = Lists.newArrayList();
    for (DataFile dataFile : SnapshotChanges.builderFor(table).build().addedDataFiles()) {
      List<Long> fileCounts =
          AvroTestHelpers.readBlockRecordCounts(table.io().newInputFile(dataFile.location()));
      counts.addAll(fileCounts.subList(0, fileCounts.size() - 1));
    }

    return counts;
  }
}

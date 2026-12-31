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

-- A Merge-on-Read table of version 9 with changes that are only in log files,
-- written by Spark 3.5.9 with hudi-spark3.5-bundle_2.12-1.2.1.
--   city=sf   base file with ids 1, 2, 3; log files update id 2 and delete id 3
--   city=nyc  base file with id 4; a log file deletes it
--   city=la   no base file; a log file holds id 5
-- The zip leaves out the .crc files and the host name in hoodie.properties.
SET hoodie.compact.inline = false;
SET hoodie.clean.automatic = false;
SET hoodie.metadata.index.column.stats.enable = false;
SET hoodie.metadata.index.partition.stats.enable = false;

CREATE TABLE v9_mor_log_files (
    id INT,
    name STRING,
    ts BIGINT,
    city STRING
) USING HUDI
PARTITIONED BY (city)
TBLPROPERTIES (
    type = 'mor',
    primaryKey = 'id',
    orderingFields = 'ts',
    'hoodie.table.version' = '9'
)
LOCATION '${hivevar:base}/v9_mor_log_files';

INSERT INTO v9_mor_log_files VALUES
    (1, 'Alice', 10, 'sf'),
    (2, 'Bob', 10, 'sf'),
    (3, 'Carol', 10, 'sf'),
    (4, 'Dan', 10, 'nyc');

UPDATE v9_mor_log_files SET name = 'Bobby', ts = 20 WHERE id = 2;

DELETE FROM v9_mor_log_files WHERE id IN (3, 4);

-- An index that can look up keys in log files lets an insert start a file group with a log file.
SET hoodie.index.type = INMEMORY;
SET hoodie.spark.sql.insert.into.operation = upsert;
INSERT INTO v9_mor_log_files VALUES (5, 'Eve', 10, 'la');

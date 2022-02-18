# flink 写数据到 hudi 并同步到hive demo
CREATE TABLE hudi_test_topic(
 volume INT PRIMARY KEY NOT ENFORCED,
 ts STRING,
 symbol STRING,
 `year` INT,
 `month` STRING,
 high DOUBLE,
 low DOUBLE,
 `key` STRING,
 `date` STRING,
 `close` DOUBLE,
 `open` DOUBLE,
 `day` STRING
)
PARTITIONED BY (`date`)
WITH (
  'connector' = 'hudi',
  'path' = 'hdfs://bmr-cluster/user/hudi/warehouse/test/hudi-test-topic',
  'table.type' = 'MERGE_ON_READ',
  'hive_sync.enable'='true',
  'hive_sync.mode' = 'hms',
  'hoodie.datasource.write.recordkey.field'='volume',
  'write.precombine.field'='ts',
  'read.streaming.enabled' = 'true',
  'read.streaming.check-interval' = '4',
  'hive_sync.metastore.uris' = 'thrift://master-2b29900-1:9083,thrift://master-2b29900-2:9083',
  'hive_sync.table'='huditesttopic',
  'hive_sync.db'='test',
  'write.tasks'='4',
  'metadata.compaction.delta_commits'='1',
  'compaction.delta_seconds'='2',
  'compaction.schedule.enabled'='true',
  'compaction.trigger.strategy'='time_elapsed',
  'compaction.timeout.seconds'='1200',
  'hoodie.compact.inline.max.delta.seconds'='1',
  'compaction.async.enabled'='true',
  'compaction.tasks'='2' 
);
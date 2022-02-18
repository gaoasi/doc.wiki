# hudi 0.9.0 适配 flink 1.12.3-5

一、修改hudi-flink包下的 org.apache.hudi.sink.StreamWriteOperatorCoordinator
1、添加属性：private transient SubtaskGateway[] gateways;
2、start() 方法中添加 this.gateways = new SubtaskGateway[this.parallelism];
3、重写方法：
  @Override
  public void subtaskReady(int subtask, SubtaskGateway gateway) {
    this.gateways[subtask] = gateway;
  }
  
  @Override
  public void notifyCheckpointAborted(long checkpointId) {
    OperatorCoordinator.super.notifyCheckpointAborted(checkpointId);
  }
4、修改sendCommitAckEvents方法
改为：
private void sendCommitAckEvents() {
    CompletableFuture<?>[] futures = IntStream.range(0, this.parallelism)
        .mapToObj(taskID -> {
          try {
            return this.gateways[taskID].sendEvent(CommitAckEvent.getInstance());
          } catch (Exception e) {
            throw new HoodieException("Error while sending commit ack event to task [" + taskID + "]", e);
          }
        }).toArray(CompletableFuture<?>[]::new);
    try {
      CompletableFuture.allOf(futures).get();
    } catch (Exception e) {
      throw new HoodieException("Error while waiting for the commit ack events to finish sending", e);
    }
  }

二、修改packaging/hudi-flink-bundle/pom.ml
#解决找不到org.apache.hadoop.hive.ql的问题：
添加如下共享
<relocation>
   <pattern>org.apache.hadoop.hive.ql.metadata.</pattern>
   <shadedPattern>${flink.bundle.shade.prefix}org.apache.hadoop.hive.ql.metadata.</shadedPattern>
</relocation>

修改为：
<include>org.apache.flink:flink-sql-connector-hive-3.1.2_${scala.binary.version}</include>
<profile>
      <id>include-flink-sql-connector-hive</id>
      <dependencies>
        <dependency>
          <groupId>org.apache.flink</groupId>
          <artifactId>flink-sql-connector-hive-3.1.2_${scala.binary.version}</artifactId>
          <version>${flink.version}</version>
        </dependency>
      </dependencies>
    </profile>
适配hive 3.1.0
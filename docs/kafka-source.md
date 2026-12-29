# 消息队列源（Kafka / RocketMQ）

Jync 可以把一个 Kafka / RocketMQ 主题里的 Jync 变更事件重放进数据库或 Redis。与 [Kafka 目标](kafka-target.md) 相反，这里 Kafka 是**源**：项目选择一个 Kafka 源（Broker 与 SASL/SSL 配置与 Kafka 目标共用），持续消费，按事件里的表名写入 JDBC 表或 Redis 缓存。

## 适用范围

- 源类型选 Kafka 或 RocketMQ；目标只能是 **JDBC 数据库**或 **Redis 缓存**，MQ → Kafka 目标会被拒绝，避免事件回环。Kafka 与 RocketMQ 共用 Broker/NameServer 与 SASL/AK-SK 配置。
- 消费的是 Jync 事件格式，不是任意二进制/JSON 业务消息；不支持 Schema Registry、Avro、Protobuf，也不做消息转换。
- 这不是 Jync 的内部事件中转：同步任务的内部队列 / Redis Stream 与 Kafka 源无关。

## 事件格式

记录 value 是 UTF-8 JSON：

```json
{
  "event": "jync.change",
  "op": "UPSERT",
  "schema": "shop",
  "table": "orders",
  "pk": {"id": 42},
  "after": {"id": 42, "name": "widget"},
  "at": "2026-12-05T06:00:00Z"
}
```

- `op`：`UPSERT` / `SNAPSHOT` / `DELETE`；`SNAPSHOT` 按 UPSERT 写入。
- `after`：完整行。数据库目标缺列时会报错重试，不会把缺失列写成 NULL。
- `pk`：UPSERT / SNAPSHOT / DELETE 都必须有；数据库目标表也必须有主键，Jync 按 `pk` 匹配行。
- `DELETE`：可以用 JSON 值（带 `pk`），也可以是 tombstone（value 为 `null`）。tombstone 的 key 必须包含 `table` 与 `pk`，因此 record key 不能用「仅主键」模式。
- 表选择为空时接收主题内全部表；非空时按 `table` 过滤（不区分大小写）。

## RocketMQ 源

源类型选 RocketMQ 时，源行填 NameServer、topic、消费组、Tag、初始位点。`DefaultMQPushConsumer` 按队列顺序消费，目标事务提交后才确认消息。遇到可重试错误会返回 `SUSPEND_CURRENT_QUEUE_A_MOMENT`，暂停当前队列并重试。同一批中可隔离的坏消息按各自的队列位点单独计数，逐条重试不计入消费者的连续失败次数。目标写入等无法逐条隔离的错误连续发生 10 次后，消费者停止并等待调度器重新启动。RocketMQ 的消费组位点由 Broker 管理，更换目标后需在 RocketMQ 侧重置位点。

## 项目设置

在项目详情页填写：

| 字段 | 说明 |
|---|---|
| 主题 | 具体 topic 名称，不支持 `{table}` 等占位符 |
| 消费组 | 留空默认 `jync-project-<项目 id>`；同组多节点由 Kafka 分配分区，但 Jync 会用租约只让一个节点消费该项目 |
| 初始位点 | `EARLIEST` / `LATEST`，只在该消费组还没有已提交位点时生效 |
| 目标 | 数据库或 Redis；数据库表名沿用「表名映射」 |

Kafka 源是持续消费：没有 Cron、没有「立即同步一轮」，页面也不提供重置进度；要重置请在 Kafka 侧重置消费组位点。

## 写入与位点

- 数据库目标：目标表已存在时读取它的列和主键；不存在时用首条事件建表（JSON 整数 → BIGINT（超出 BIGINT 的整数按 DECIMAL）、带小数的数字 → DECIMAL、JSON 布尔 → BOOLEAN（按目标方言落地）、JSON 字符串 → VARCHAR(4000)；主键列取 `pk`，字符串主键宽度收敛到 255 以保证各库可建索引）。Jync 的 DECIMAL 以 JSON 数字发布，自建表会保留数值类型；时间与二进制仍是 JSON 字符串，自建表里会是文本，需要原生类型请先建好目标表。之后的事件必须包含完整 `after`。
自建表的列型按**首条事件**推断；若同一列后续事件带来更宽的类型（先整数后小数等），写入按已建列型截断/转换——源列类型可能混合时请先建好目标表。Jync 自己的 MQ 目标不受此影响：DECIMAL 一律带标度发布（`100.00` 不会写成 `100`），中继两跳的列型推断是稳定的。
- Redis 目标：按事件推断列与主键，key 形如 `<keyPrefix><表名>:<主键...>`，投影契约与 CDC 的 Redis 目标一致。
- 位点是 Kafka 消费组：**目标事务提交成功后**才 `commitSync`。进程在两者之间崩溃会重放这一批；目标 upsert/delete 幂等，语义为 at-least-once。
- Kafka 重试时只回退本轮读到记录、且仍分配给当前消费者的分区。没有已提交位点的分区从本轮第一条记录重新读取。即使选择了 `LATEST`，其他分区也保留原来的读取位置。
- 项目详情页显示每个分区已提交的位点（`topic / partition / offset`）。多实例部署时租约保证同一项目只有一个节点在消费。
- 更换目标（JDBC ↔ Redis 或换库）时，停止状态下保存会尝试删除该消费组在此主题上的已提交位点，让新目标按初始位点重放；若 Broker 拒绝（组仍活跃或无权限），日志会给出提示，需在 Kafka 侧手工重置位点后再启动。

## 预检与排查

预检会检查 Broker 可达、主题存在及分区、抽样事件的格式，以及目标（数据库连通或 Redis 目标存在）。

- `主题不存在`：确认主题名、Broker 与账号的 READ 权限。
- `事件缺少行字段`：生产端必须发送完整 `after`；Jync CDC / ETL 的默认输出满足该要求。
- `Kafka 记录 key 缺失`：tombstone 无法确定表；改用 JSON DELETE，或把生产端的 key 模式改成 `schema + 表 + 主键`。
- 目标连接中断、外键失败、无法明确分类的完整性错误（例如 SQLState `23000`）会保留位点并重试。子行先到时，请在目标库补齐父行。若父行排在同一队列后面，等它自行消费可能一直无法解除阻塞。
- 目标表缺少主键或出现同名表跨 schema 冲突时，修正目标表或项目配置后再重试。
- 解码失败、事件缺列、字段过长等记录级错误，以及明确识别的非空、唯一或检查约束错误（如 `23502`、`23505`、`23514`）会按消息位置计次。同一位置在同一处理阶段失败 3 次后，Jync 记 ERROR 并**跳过该记录**。请根据日志中的主题、分区或队列和偏移量定位事件，修正后补发。
- 确认一批消息只清除这批消息的计数。空轮询和其他分区或队列的成功投递不会重置失败消息的计数。每个消费者在内存中最多保留 8,192 个位置与阶段组合，重启或因容量限制淘汰旧计数后，相关记录再次投递时从头计次。

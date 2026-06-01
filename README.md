# RocketMQ Demo

基于 **RocketMQ 5.1.4** 的功能测试项目。

## 功能覆盖

- ✅ Topic 创建（Admin API）
- ✅ 消息生产（同步发送、带 Key）
- ✅ 普通消费（Push 模式，消费全量消息）
- ✅ Tag 过滤消费（Broker 端过滤）

## 项目结构

```
src/main/java/com/demo/
├── RocketMQDemoMain.java        # 主入口（一键运行全流程）
├── config/RocketMQConfig.java   # 地址、Topic、Tag、Group 配置
├── admin/TopicAdmin.java        # Topic 创建 / 查询
├── producer/DemoProducer.java   # 消息生产者
└── consumer/
    ├── NormalConsumer.java      # 普通消费者（消费所有消息）
    └── FilteredConsumer.java    # 过滤消费者（只消费 TAG_ORDER / TAG_NOTIFY）
```

## 前置条件

启动 RocketMQ（本地已有 NameServer + Broker 即可）：
- NameServer: `localhost:9876`
- Broker:     `localhost:10911`

如需修改地址，编辑 `src/main/java/com/demo/config/RocketMQConfig.java`。

## 快速启动

```bash
# 编译
mvn clean package -DskipTests

# 运行完整 Demo
mvn exec:java -Dexec.mainClass="com.demo.RocketMQDemoMain"
```

## 单独运行各模块

```bash
# 仅创建 Topic
mvn exec:java -Dexec.mainClass="com.demo.admin.TopicAdmin"

# 启动普通消费者
mvn exec:java -Dexec.mainClass="com.demo.consumer.NormalConsumer"

# 启动过滤消费者
mvn exec:java -Dexec.mainClass="com.demo.consumer.FilteredConsumer"

# 发送消息
mvn exec:java -Dexec.mainClass="com.demo.producer.DemoProducer"
```

## Tag 过滤说明

```
TOPIC_FILTERED 消息流向：
  TAG_ORDER  ──→ FilteredConsumer ✅ → 订单处理
  TAG_NOTIFY ──→ FilteredConsumer ✅ → 通知处理
  TAG_LOG    ──→ Broker 端过滤   ❌ → 不推送
```

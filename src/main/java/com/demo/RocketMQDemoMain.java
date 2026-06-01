package com.demo;

import com.demo.admin.TopicAdmin;
import com.demo.consumer.FilteredConsumer;
import com.demo.consumer.NormalConsumer;
import com.demo.producer.DemoProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * RocketMQ Demo 主入口
 * 流程：① 创建 Topic → ② 启动消费者 → ③ 发送消息 → ④ 等待消费
 */
public class RocketMQDemoMain {

    private static final Logger log = LoggerFactory.getLogger(RocketMQDemoMain.class);

    public static void main(String[] args) throws Exception {
        log.info("======================================");
        log.info("   RocketMQ Demo 开始");
        log.info("======================================");

        // Step 1: 创建 Topic
        log.info("\n【Step 1】创建 Topic");
        TopicAdmin.initAllTopics();
        Thread.sleep(1000);

        // Step 2: 启动消费者
        log.info("\n【Step 2】启动消费者");
        NormalConsumer normalConsumer     = new NormalConsumer();
        FilteredConsumer filteredConsumer = new FilteredConsumer();
        Thread.sleep(2000);

        // Step 3: 发送消息
        log.info("\n【Step 3】发送消息");
        DemoProducer producer = new DemoProducer();
        try {
            producer.sendNormal("Hello RocketMQ - 普通消息 #1");
            producer.sendNormal("Hello RocketMQ - 普通消息 #2");
            producer.sendBatchDemo(2);
        } finally {
            producer.shutdown();
        }

        // Step 4: 等待消费
        log.info("\n【Step 4】等待消费处理（10s）...");
        Thread.sleep(10_000);

        log.info("\n======================================");
        log.info("   Demo 结束，关闭消费者");
        log.info("======================================");
        normalConsumer.shutdown();
        filteredConsumer.shutdown();
    }
}

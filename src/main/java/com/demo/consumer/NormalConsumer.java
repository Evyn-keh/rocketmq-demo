package com.demo.consumer;

import com.demo.config.RocketMQConfig;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * 普通消费者 —— 消费 TOPIC_NORMAL 全量消息（不做 Tag 过滤）
 */
public class NormalConsumer {

    private static final Logger log = LoggerFactory.getLogger(NormalConsumer.class);

    private final DefaultMQPushConsumer consumer;

    public NormalConsumer() throws MQClientException {
        consumer = new DefaultMQPushConsumer(RocketMQConfig.CONSUMER_GROUP_ALL);
        consumer.setNamesrvAddr(RocketMQConfig.NAMESRV_ADDR);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.subscribe(RocketMQConfig.TOPIC_NORMAL, "*");

        consumer.registerMessageListener(new MessageListenerConcurrently() {
            @Override
            public ConsumeConcurrentlyStatus consumeMessage(
                    List<MessageExt> msgs, ConsumeConcurrentlyContext context) {
                for (MessageExt msg : msgs) {
                    String body = new String(msg.getBody(), StandardCharsets.UTF_8);
                    log.info("📨 [NormalConsumer] MsgId={} | Tag={} | QueueId={} | Body={}",
                            msg.getMsgId(), msg.getTags(), msg.getQueueId(), body);
                }
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            }
        });

        consumer.start();
        log.info("🚀 NormalConsumer 启动成功, Group={}", RocketMQConfig.CONSUMER_GROUP_ALL);
    }

    public void shutdown() {
        consumer.shutdown();
        log.info("🛑 NormalConsumer 已关闭");
    }

    public static void main(String[] args) throws Exception {
        NormalConsumer consumer = new NormalConsumer();
        log.info("🔄 等待消息中，按 Ctrl+C 退出...");
        Runtime.getRuntime().addShutdownHook(new Thread(consumer::shutdown));
    }
}

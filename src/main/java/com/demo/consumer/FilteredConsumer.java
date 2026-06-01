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
 * 过滤消费者 —— 只消费 TAG_ORDER || TAG_NOTIFY，TAG_LOG 由 Broker 端过滤
 */
public class FilteredConsumer {

    private static final Logger log = LoggerFactory.getLogger(FilteredConsumer.class);

    private final DefaultMQPushConsumer consumer;

    public FilteredConsumer() throws MQClientException {
        consumer = new DefaultMQPushConsumer(RocketMQConfig.CONSUMER_GROUP_FILTERED);
        consumer.setNamesrvAddr(RocketMQConfig.NAMESRV_ADDR);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);

        String tagFilter = RocketMQConfig.TAG_ORDER + " || " + RocketMQConfig.TAG_NOTIFY;
        consumer.subscribe(RocketMQConfig.TOPIC_FILTERED, tagFilter);
        log.info("📋 Tag 过滤表达式: [{}]", tagFilter);

        consumer.registerMessageListener(new MessageListenerConcurrently() {
            @Override
            public ConsumeConcurrentlyStatus consumeMessage(
                    List<MessageExt> msgs, ConsumeConcurrentlyContext context) {
                for (MessageExt msg : msgs) {
                    String body = new String(msg.getBody(), StandardCharsets.UTF_8);
                    log.info("📨 [FilteredConsumer] MsgId={} | Tag={} | QueueId={} | Body={}",
                            msg.getMsgId(), msg.getTags(), msg.getQueueId(), body);
                    handleByTag(msg.getTags(), body);
                }
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            }
        });

        consumer.start();
        log.info("🚀 FilteredConsumer 启动成功, Group={}", RocketMQConfig.CONSUMER_GROUP_FILTERED);
    }

    private void handleByTag(String tag, String body) {
        if (RocketMQConfig.TAG_ORDER.equals(tag)) {
            log.info("  📦 [订单处理] {}", body);
        } else if (RocketMQConfig.TAG_NOTIFY.equals(tag)) {
            log.info("  🔔 [通知处理] {}", body);
        } else {
            log.warn("  ❓ 未知 Tag: {}", tag);
        }
    }

    public void shutdown() {
        consumer.shutdown();
        log.info("🛑 FilteredConsumer 已关闭");
    }

    public static void main(String[] args) throws Exception {
        FilteredConsumer consumer = new FilteredConsumer();
        log.info("🔄 等待过滤消息中（TAG_ORDER / TAG_NOTIFY），按 Ctrl+C 退出...");
        Runtime.getRuntime().addShutdownHook(new Thread(consumer::shutdown));
    }
}

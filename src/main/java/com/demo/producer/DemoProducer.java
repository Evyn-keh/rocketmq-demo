package com.demo.producer;

import com.demo.config.RocketMQConfig;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

/**
 * 消息生产者 —— 支持普通消息、带 Tag 消息、批量发送
 */
public class DemoProducer {

    private static final Logger log = LoggerFactory.getLogger(DemoProducer.class);

    private final DefaultMQProducer producer;

    public DemoProducer() throws MQClientException {
        producer = new DefaultMQProducer(RocketMQConfig.PRODUCER_GROUP);
        producer.setNamesrvAddr(RocketMQConfig.NAMESRV_ADDR);
        producer.setSendMsgTimeout(RocketMQConfig.SEND_TIMEOUT_MS);
        producer.setRetryTimesWhenSendFailed(3);
        producer.start();
        log.info("🚀 Producer 启动成功, Group={}", RocketMQConfig.PRODUCER_GROUP);
    }

    public SendResult sendNormal(String body) throws Exception {
        Message msg = new Message(
                RocketMQConfig.TOPIC_NORMAL,
                body.getBytes(StandardCharsets.UTF_8)
        );
        SendResult result = producer.send(msg);
        printResult("普通消息", body, result);
        return result;
    }

    public SendResult sendWithTag(String tag, String body) throws Exception {
        Message msg = new Message(
                RocketMQConfig.TOPIC_FILTERED,
                tag,
                body.getBytes(StandardCharsets.UTF_8)
        );
        msg.setKeys("KEY_" + System.currentTimeMillis());
        SendResult result = producer.send(msg);
        printResult("Tag[" + tag + "]", body, result);
        return result;
    }

    public void sendBatchDemo(int countPerTag) throws Exception {
        String[] tags = {RocketMQConfig.TAG_ORDER, RocketMQConfig.TAG_NOTIFY, RocketMQConfig.TAG_LOG};
        log.info("---- 批量发送，每个 Tag {} 条 ----", countPerTag);
        for (String tag : tags) {
            for (int i = 1; i <= countPerTag; i++) {
                String body = String.format("{\"tag\":\"%s\",\"seq\":%d,\"ts\":%d}", tag, i, System.currentTimeMillis());
                sendWithTag(tag, body);
                Thread.sleep(50);
            }
        }
        log.info("---- 批量发送完成 ----");
    }

    public void shutdown() {
        producer.shutdown();
        log.info("🛑 Producer 已关闭");
    }

    private void printResult(String type, String body, SendResult result) {
        if (result.getSendStatus() == SendStatus.SEND_OK) {
            log.info("✅ [{}] 发送成功 | MsgId={} | QueueId={} | Body={}",
                    type, result.getMsgId(), result.getMessageQueue().getQueueId(), body);
        } else {
            log.warn("⚠️ [{}] 状态异常: {}", type, result.getSendStatus());
        }
    }

    public static void main(String[] args) throws Exception {
        DemoProducer producer = new DemoProducer();
        try {
            producer.sendNormal("Hello RocketMQ - 普通消息 #1");
            producer.sendNormal("Hello RocketMQ - 普通消息 #2");
            producer.sendBatchDemo(3);
        } finally {
            producer.shutdown();
        }
    }
}

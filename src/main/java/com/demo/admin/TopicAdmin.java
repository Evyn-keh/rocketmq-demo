package com.demo.admin;

import com.demo.config.RocketMQConfig;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Topic 管理工具类 —— 创建、查询 Topic
 */
public class TopicAdmin {

    private static final Logger log = LoggerFactory.getLogger(TopicAdmin.class);

    public static void createTopic(String topicName, int queueNum) throws Exception {
        DefaultMQAdminExt adminExt = new DefaultMQAdminExt();
        adminExt.setNamesrvAddr(RocketMQConfig.NAMESRV_ADDR);
        adminExt.setAdminExtGroup("ADMIN_GROUP_" + System.currentTimeMillis());
        try {
            adminExt.start();
            TopicConfig topicConfig = new TopicConfig();
            topicConfig.setTopicName(topicName);
            topicConfig.setReadQueueNums(queueNum);
            topicConfig.setWriteQueueNums(queueNum);
            topicConfig.setPerm(6);
            adminExt.createAndUpdateTopicConfig(RocketMQConfig.BROKER_ADDR, topicConfig);
            log.info("✅ Topic 创建成功: {} (队列数={})", topicName, queueNum);
        } catch (MQClientException e) {
            log.error("❌ Topic 创建失败: {}", topicName, e);
            throw e;
        } finally {
            adminExt.shutdown();
        }
    }

    public static boolean topicExists(String topicName) {
        DefaultMQAdminExt adminExt = new DefaultMQAdminExt();
        adminExt.setNamesrvAddr(RocketMQConfig.NAMESRV_ADDR);
        adminExt.setAdminExtGroup("ADMIN_CHECK_" + System.currentTimeMillis());
        try {
            adminExt.start();
            adminExt.examineTopicStats(topicName);
            return true;
        } catch (Exception e) {
            return false;
        } finally {
            adminExt.shutdown();
        }
    }

    public static void initAllTopics() throws Exception {
        log.info("==== 开始初始化 Topic ====");
        createTopic(RocketMQConfig.TOPIC_NORMAL,   4);
        createTopic(RocketMQConfig.TOPIC_FILTERED, 4);
        log.info("==== Topic 初始化完成 ====");
    }

    public static void main(String[] args) throws Exception {
        initAllTopics();
    }
}

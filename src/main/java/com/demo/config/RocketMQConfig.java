package com.demo.config;

/**
 * RocketMQ 连接配置
 */
public class RocketMQConfig {

    public static final String NAMESRV_ADDR = "localhost:9876";
    public static final String BROKER_ADDR  = "localhost:10911";

    public static final String TOPIC_NORMAL   = "DEMO_TOPIC_NORMAL";
    public static final String TOPIC_FILTERED = "DEMO_TOPIC_FILTERED";

    public static final String TAG_ORDER  = "TAG_ORDER";
    public static final String TAG_NOTIFY = "TAG_NOTIFY";
    public static final String TAG_LOG    = "TAG_LOG";

    public static final String PRODUCER_GROUP          = "DEMO_PRODUCER_GROUP";
    public static final String CONSUMER_GROUP_ALL      = "DEMO_CONSUMER_GROUP_ALL";
    public static final String CONSUMER_GROUP_FILTERED = "DEMO_CONSUMER_GROUP_FILTERED";

    public static final int SEND_TIMEOUT_MS  = 3000;
    public static final int ADMIN_TIMEOUT_MS = 5000;
}

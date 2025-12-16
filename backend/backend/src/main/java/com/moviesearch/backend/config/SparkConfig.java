package com.moviesearch.backend.config;

import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

@Configuration
public class SparkConfig {
    private static final Logger log = LoggerFactory.getLogger(SparkConfig.class);

    @Value("${spark.master:local[*]}")
    private String sparkMaster;

    @Value("${spark.app.name:MovieRatingProcessor}")
    private String appName;

    @Value("${spark.driver.memory:2g}")
    private String driverMemory;

    @Value("${spark.executor.memory:2g}")
    private String executorMemory;

    @Bean
    @Primary
    public SparkSession sparkSession() {
        log.info("初始化SparkSession: appName={}, master={}", appName, sparkMaster);

        try {
            SparkSession spark = SparkSession.builder()
                    .appName(appName)
                    .master(sparkMaster)
                    .config("spark.driver.memory", driverMemory)
                    .config("spark.executor.memory", executorMemory)
                    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                    .config("spark.sql.warehouse.dir", "file:///tmp/spark-warehouse")
                    .config("spark.driver.allowMultipleContexts", "true")
                    .getOrCreate();

            log.info("SparkSession初始化成功，版本: {}", spark.version());
            return spark;
        } catch (Exception e) {
            log.error("初始化SparkSession失败", e);
            throw new RuntimeException("无法初始化SparkSession", e);
        }
    }
}
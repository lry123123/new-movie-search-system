package com.moviesearch.backend;

import com.moviesearch.backend.service.HBaseService;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class BackendApplication implements CommandLineRunner {
    private static final Logger log = LoggerFactory.getLogger(BackendApplication.class);

    @Autowired
    private HBaseService hBaseService;

    @Autowired(required = false)
    private SparkSession sparkSession;

    public static void main(String[] args) {
        SpringApplication.run(BackendApplication.class, args);
    }

    @Override
    public void run(String... args) throws Exception {
        log.info("=== 电影评分网站后端启动 ===");

        log.info("初始化HBase表...");
        try {
            hBaseService.createTable();
        } catch (Exception e) {
            log.warn("HBase表初始化失败（可能是连接问题）: {}", e.getMessage());
        }

        // 测试Spark连接但不执行操作
        if (sparkSession != null) {
            try {
                log.info("SparkSession初始化成功，版本: {}", sparkSession.version());
                log.info("Spark应用名称: {}", sparkSession.conf().get("spark.app.name", "未设置"));
                log.info("Spark Master: {}", sparkSession.conf().get("spark.master", "未设置"));

            } catch (Exception e) {
                log.error("Spark初始化检查失败: {}", e.getMessage());
                // 不要抛出异常，让应用继续
            }
        } else {
            log.warn("SparkSession未初始化，请检查Spark配置");
        }

        log.info("=== 应用启动完成 ===");
        log.info("服务地址: http://localhost:8080");
    }
}
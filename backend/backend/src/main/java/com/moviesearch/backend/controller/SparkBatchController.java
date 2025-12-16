package com.moviesearch.backend.controller;

import com.moviesearch.backend.model.ApiResponse;
import com.moviesearch.backend.service.SparkBatchService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/spark")
@CrossOrigin(origins = "*")
public class SparkBatchController {
    private static final Logger log = LoggerFactory.getLogger(SparkBatchController.class);

    @Autowired
    private SparkBatchService sparkBatchService;

    /**
     * 启动批量计算任务
     */
    @PostMapping("/batch/start")
    public ApiResponse<String> startBatchCalculation() {
        log.info("接收批量计算请求");

        try {
            sparkBatchService.batchCalculateRatings();
            return ApiResponse.success("批量计算任务已完成");
        } catch (Exception e) {
            log.error("启动批量计算失败", e);
            return ApiResponse.error("启动批量计算失败: " + e.getMessage());
        }
    }

    /**
     * 检查批量计算状态
     */
    @GetMapping("/batch/status")
    public ApiResponse<String> getBatchStatus() {
        return ApiResponse.success("批量计算服务就绪");
    }

    /**
     * 测试Spark连接
     */
    @GetMapping("/test")
    public ApiResponse<String> testSpark() {
        log.info("测试Spark连接");

        try {
            String result = sparkBatchService.testSparkConnection();
            return ApiResponse.success(result);
        } catch (Exception e) {
            log.error("Spark连接测试失败", e);
            return ApiResponse.error("Spark连接测试失败: " + e.getMessage());
        }
    }

    /**
     * 获取Spark信息
     */
    @GetMapping("/info")
    public ApiResponse<String> getSparkInfo() {
        try {
            String info = sparkBatchService.getSparkInfo();
            return ApiResponse.success(info);
        } catch (Exception e) {
            log.error("获取Spark信息失败", e);
            return ApiResponse.error("获取Spark信息失败: " + e.getMessage());
        }
    }
}
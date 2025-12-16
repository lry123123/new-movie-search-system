package com.moviesearch.backend.controller;

import com.moviesearch.backend.model.ApiResponse;
import com.moviesearch.backend.service.StreamingService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/streaming")
@CrossOrigin(origins = "*")
public class StreamingController {
    private static final Logger log = LoggerFactory.getLogger(StreamingController.class);

    @Autowired
    private StreamingService streamingService;

    /**
     * 启动实时流计算
     */
    @PostMapping("/start")
    public ApiResponse<String> startStreaming() {
        log.info("启动实时流计算");

        try {
            streamingService.startStreaming();
            return ApiResponse.success("实时流计算已启动");
        } catch (Exception e) {
            log.error("启动流计算失败", e);
            return ApiResponse.error("启动失败: " + e.getMessage());
        }
    }

    /**
     * 停止实时流计算
     */
    @PostMapping("/stop")
    public ApiResponse<String> stopStreaming() {
        log.info("停止实时流计算");

        try {
            streamingService.stopStreaming();
            return ApiResponse.success("实时流计算已停止");
        } catch (Exception e) {
            log.error("停止流计算失败", e);
            return ApiResponse.error("停止失败: " + e.getMessage());
        }
    }

    /**
     * 获取热门电影列表
     */
    @GetMapping("/hot-movies")
    public ApiResponse<List<Map<String, Object>>> getHotMovies() {
        log.info("获取热门电影列表");

        try {
            List<Map<String, Object>> hotMovies = streamingService.getHotMovies();
            return ApiResponse.success(hotMovies);
        } catch (Exception e) {
            log.error("获取热门电影失败", e);
            return ApiResponse.error("获取失败: " + e.getMessage());
        }
    }

    /**
     * 获取流计算状态
     */
    @GetMapping("/status")
    public ApiResponse<Map<String, Object>> getStreamingStatus() {
        Map<String, Object> status = new HashMap<>();

        try {
            status.put("streamingActive", streamingService.isStreamingActive());
            status.put("service", "实时热门电影计算");
            status.put("description", "计算最近10分钟评分最多的10部电影");
            status.put("windowSize", "10分钟");
            status.put("updateInterval", "5分钟");

            return ApiResponse.success(status);
        } catch (Exception e) {
            log.error("获取流计算状态失败", e);
            return ApiResponse.error("获取状态失败: " + e.getMessage());
        }
    }
}
package com.moviesearch.backend.controller;

import com.moviesearch.backend.model.ApiResponse;
import com.moviesearch.backend.model.Movie;
import com.moviesearch.backend.service.HBaseService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.ArrayList;  // 添加这个导入
import java.util.List;

@RestController
@RequestMapping("/api/movie")
@CrossOrigin(origins = "*")
public class MovieController {
    private static final Logger log = LoggerFactory.getLogger(MovieController.class);

    @Autowired
    private HBaseService hBaseService;

    @GetMapping("/search")
    public ApiResponse<List<Movie>> searchMovies(@RequestParam String title) {
        log.info("接收搜索请求: {}", title);

        if (title == null || title.trim().isEmpty()) {
            log.info("空输入，返回错误");
            return ApiResponse.error("请输入电影名称");
        }

        try {
            List<Movie> movies = hBaseService.searchMoviesByTitle(title.trim());

            if (movies.isEmpty()) {
                log.info("未找到电影: {}", title);
                return ApiResponse.error("未找到该电影");
            }

            log.info("成功找到 {} 部电影", movies.size());
            return ApiResponse.success(movies);
        } catch (IOException e) {
            log.error("搜索电影失败", e);
            return ApiResponse.error("搜索失败，请稍后重试");
        }
    }

    @GetMapping("/health")
    public ApiResponse<String> healthCheck() {
        log.info("健康检查请求");
        return ApiResponse.success("后端服务正常运行中 - Mock数据模式");
    }

}
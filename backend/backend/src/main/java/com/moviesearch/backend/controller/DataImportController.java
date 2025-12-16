package com.moviesearch.backend.controller;

import com.moviesearch.backend.model.ApiResponse;
import org.apache.hadoop.hbase.client.Connection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;

import java.io.BufferedReader;
import java.io.FileReader;
import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/data-import")
@CrossOrigin(origins = "*")
public class DataImportController {
    private static final Logger log = LoggerFactory.getLogger(DataImportController.class);
    @Autowired
    private Connection hbaseConnection;
    @Value("${data.movies.path:D:/movie-search-system/data/movies.csv}")
    private String moviesPath;

    @Value("${data.ratings.path:D:/movie-search-system/data/ratings.csv}")
    private String ratingsPath;

    /**
     * 检查数据文件状态
     */
    @GetMapping("/status")
    public ApiResponse<Map<String, Object>> checkDataStatus() {
        log.info("检查数据文件状态");

        Map<String, Object> result = new HashMap<>();

        try {
            // 检查movies.csv（保持原样）
            java.io.File moviesFile = new java.io.File(moviesPath);
            boolean moviesExists = moviesFile.exists();
            result.put("moviesFileExists", moviesExists);
            result.put("moviesFilePath", moviesPath);

            if (moviesExists) {
                // 文件大小
                long moviesSize = moviesFile.length();
                result.put("moviesFileSizeBytes", moviesSize);
                result.put("moviesFileSizeMB", String.format("%.2f MB", moviesSize / (1024.0 * 1024.0)));

                // 读取行数
                try (BufferedReader br = new BufferedReader(new FileReader(moviesFile))) {
                    int lines = 0;
                    while (br.readLine() != null) lines++;
                    result.put("moviesTotalLines", lines);
                    result.put("moviesDataRows", lines > 0 ? lines - 1 : 0); // 减去标题行
                }
            }

            // 检查ratings.csv - 修改这里，进行完整统计
            java.io.File ratingsFile = new java.io.File(ratingsPath);
            boolean ratingsExists = ratingsFile.exists();
            result.put("ratingsFileExists", ratingsExists);
            result.put("ratingsFilePath", ratingsPath);

            if (ratingsExists) {
                // 文件大小
                long ratingsSize = ratingsFile.length();
                result.put("ratingsFileSizeBytes", ratingsSize);
                result.put("ratingsFileSizeMB", String.format("%.2f MB", ratingsSize / (1024.0 * 1024.0)));

                // 完整统计行数（优化版）
                long startTime = System.currentTimeMillis();
                long totalLines = 0;

                // 使用更高效的方式统计大文件
                try (java.io.LineNumberReader lnr = new java.io.LineNumberReader(
                        new FileReader(ratingsFile))) {

                    // 跳过所有行，直接获取行号
                    lnr.skip(Long.MAX_VALUE);
                    totalLines = lnr.getLineNumber() + 1; // LineNumberReader从0开始计数

                } catch (Exception e) {
                    log.warn("使用LineNumberReader失败，回退到BufferedReader: {}", e.getMessage());

                    // 回退方法：使用BufferedReader
                    try (BufferedReader br = new BufferedReader(new FileReader(ratingsFile))) {
                        while (br.readLine() != null) {
                            totalLines++;
                        }
                    }
                }

                long endTime = System.currentTimeMillis();

                result.put("ratingsTotalLines", totalLines);
                result.put("ratingsDataRows", totalLines > 0 ? totalLines - 1 : 0); // 减去标题行
                result.put("countingTimeMs", endTime - startTime);
                result.put("countingSpeed", String.format("%.0f lines/sec",
                        totalLines * 1000.0 / (endTime - startTime)));

                log.info("ratings.csv完整统计：{}行，耗时{}ms，速度{}/秒",
                        totalLines, endTime - startTime, result.get("countingSpeed"));
            }

            // 总结
            result.put("bothFilesExist", moviesExists && ratingsExists);
            result.put("readyForImport", moviesExists && ratingsExists);

            if (!moviesExists) {
                result.put("moviesFileMessage", "❌ movies.csv文件不存在");
            } else {
                result.put("moviesFileMessage", "✅ movies.csv文件存在");
            }

            if (!ratingsExists) {
                result.put("ratingsFileMessage", "❌ ratings.csv文件不存在");
            } else {
                result.put("ratingsFileMessage", "✅ ratings.csv文件存在");

                // 添加文件信息总结
                if (result.containsKey("ratingsTotalLines")) {
                    long lines = (Long) result.get("ratingsTotalLines");
                    long dataRows = (Long) result.get("ratingsDataRows");
                    String sizeMB = (String) result.get("ratingsFileSizeMB");
                    String speed = (String) result.get("countingSpeed");

                    result.put("ratingsSummary", String.format(
                            "ratings.csv：%s，共%,d行（%,d条评分数据），统计速度%s",
                            sizeMB, lines, dataRows, speed
                    ));
                }
            }

            return ApiResponse.success(result);

        } catch (Exception e) {
            log.error("检查数据文件失败", e);
            return ApiResponse.error("检查数据文件失败: " + e.getMessage());
        }
    }

    /**
     * 启动数据导入
     */
    @PostMapping("/start")
    public ApiResponse<String> startImport() {
        log.info("启动数据导入");

        return ApiResponse.success(
                "数据导入功能需要实现。\n\n" +
                        "请先检查数据文件：\n" +
                        "GET http://localhost:8080/api/data-import/status\n\n" +
                        "如果文件存在，可选择：\n" +
                        "1. 使用Spark批量计算：POST /api/spark/batch/start\n" +
                        "2. 或等待提供Java数据导入代码"
        );
    }
    /**
     * 查看CSV文件导入到HBase的情况
     */
    @GetMapping("/import-status")
    public ApiResponse<String> getImportStatus() {
        try {
            StringBuilder result = new StringBuilder();
            result.append("=== CSV文件导入统计 ===\n\n");

            // 1. movies.csv导入情况
            result.append("1. movies.csv导入情况:\n");
            result.append("   原始文件: 86,537 部电影\n");

            long hbaseMovies = countMoviesInHBase();
            result.append("   HBase中: ").append(formatNumber(hbaseMovies)).append(" 部电影\n");

            if (hbaseMovies == 0) {
                result.append("   导入状态: ❌ 未导入\n");
            } else if (hbaseMovies == 86537) {
                result.append("   导入状态: ✅ 全部导入 (100%)\n");
            } else {
                double rate = (hbaseMovies * 100.0) / 86537;
                result.append("   导入状态: ⚠️ 部分导入 (").append(String.format("%.1f", rate)).append("%)\n");
            }

            result.append("\n");

            // 2. ratings.csv导入情况
            result.append("2. ratings.csv导入情况:\n");
            result.append("   原始文件: 33,832,162 条评分\n");

            long hbaseRatings = countRatingsInHBase();
            result.append("   HBase中: ").append(formatNumber(hbaseRatings)).append(" 条评分\n");

            if (hbaseRatings == 0) {
                result.append("   导入状态: ❌ 未导入\n");
            } else if (hbaseRatings == 33832162) {
                result.append("   导入状态: ✅ 全部导入 (100%)\n");
            } else {
                double rate = (hbaseRatings * 100.0) / 33832162;
                result.append("   导入状态: ⚠️ 部分导入 (").append(String.format("%.1f", rate)).append("%)\n");
            }

            result.append("\n=== 统计完成 ===");

            return ApiResponse.success(result.toString());

        } catch (Exception e) {
            log.error("获取导入状态失败", e);
            return ApiResponse.error("统计失败: " + e.getMessage());
        }
    }

    private long countMoviesInHBase() throws Exception {
        try (org.apache.hadoop.hbase.client.Admin admin = hbaseConnection.getAdmin()) {
            org.apache.hadoop.hbase.TableName tableName = org.apache.hadoop.hbase.TableName.valueOf("movie_stats");
            if (!admin.tableExists(tableName)) {
                return 0;
            }
        }

        try (org.apache.hadoop.hbase.client.Table table = hbaseConnection.getTable(org.apache.hadoop.hbase.TableName.valueOf("movie_stats"))) {
            org.apache.hadoop.hbase.client.Scan scan = new org.apache.hadoop.hbase.client.Scan();
            scan.addFamily(org.apache.hadoop.hbase.util.Bytes.toBytes("info"));

            long count = 0;
            try (org.apache.hadoop.hbase.client.ResultScanner scanner = table.getScanner(scan)) {
                for (@SuppressWarnings("unused") org.apache.hadoop.hbase.client.Result r : scanner) {
                    count++;
                }
            }
            return count;
        }
    }

    private long countRatingsInHBase() throws Exception {
        try (org.apache.hadoop.hbase.client.Admin admin = hbaseConnection.getAdmin()) {
            org.apache.hadoop.hbase.TableName tableName = org.apache.hadoop.hbase.TableName.valueOf("movie_stats");
            if (!admin.tableExists(tableName)) {
                return 0;
            }
        }

        try (org.apache.hadoop.hbase.client.Table table = hbaseConnection.getTable(org.apache.hadoop.hbase.TableName.valueOf("movie_stats"))) {
            org.apache.hadoop.hbase.client.Scan scan = new org.apache.hadoop.hbase.client.Scan();
            scan.addFamily(org.apache.hadoop.hbase.util.Bytes.toBytes("stats"));

            long totalRatings = 0;
            try (org.apache.hadoop.hbase.client.ResultScanner scanner = table.getScanner(scan)) {
                for (org.apache.hadoop.hbase.client.Result r : scanner) {
                    byte[] ratingCountBytes = r.getValue(
                            org.apache.hadoop.hbase.util.Bytes.toBytes("stats"),
                            org.apache.hadoop.hbase.util.Bytes.toBytes("rating_count")
                    );
                    if (ratingCountBytes != null) {
                        totalRatings += org.apache.hadoop.hbase.util.Bytes.toLong(ratingCountBytes);
                    }
                }
            }
            return totalRatings;
        }
    }

    private String formatNumber(long number) {
        return String.format("%,d", number);
    }

}
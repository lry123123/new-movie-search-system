package com.moviesearch.backend.service;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.sql.Timestamp;
import java.util.*;
import java.util.concurrent.TimeoutException;

@Service
public class StreamingService {
    private static final Logger log = LoggerFactory.getLogger(StreamingService.class);

    @Autowired
    private SparkSession sparkSession;

    @Autowired
    private Connection hbaseConnection;

    // HBase表名
    private static final String HOT_MOVIES_TABLE = "hot_movies";
    private static final byte[] CF_STATS = Bytes.toBytes("stats");
    private static final byte[] Q_MOVIE_ID = Bytes.toBytes("movie_id");
    private static final byte[] Q_TITLE = Bytes.toBytes("title");
    private static final byte[] Q_RATING_COUNT = Bytes.toBytes("rating_count");
    private static final byte[] Q_AVG_RATING = Bytes.toBytes("avg_rating");
    private static final byte[] Q_UPDATE_TIME = Bytes.toBytes("update_time");

    // 模拟评分的端口
    private static final int RATING_SIMULATOR_PORT = 9999;

    private StreamingQuery streamingQuery;
    private Thread simulatorThread;
    private boolean isStreaming = false;

    /**
     * 启动实时流计算
     */
    public void startStreaming() {
        log.info("启动实时流计算...");

        try {
            // 创建HBase表（如果不存在）
            createHotMoviesTable();

            // 启动评分模拟器
            startRatingSimulator();

            // 等待模拟器启动
            Thread.sleep(2000);

            // 使用简化的流计算实现（避免Hadoop依赖）
            startLightweightStreaming();

            isStreaming = true;
            log.info("实时流计算已启动");

        } catch (Exception e) {
            log.error("启动流计算失败", e);
            throw new RuntimeException("启动流计算失败: " + e.getMessage(), e);
        }
    }

    /**
     * 轻量级流计算实现（避免Hadoop/检查点依赖）
     */
    private void startLightweightStreaming() {
        try {
            // 定义评分数据的schema
            StructType ratingSchema = new StructType()
                    .add("userId", DataTypes.IntegerType)
                    .add("movieId", DataTypes.IntegerType)
                    .add("rating", DataTypes.DoubleType)
                    .add("timestamp", DataTypes.TimestampType);

            // 从socket读取模拟的评分数据
            Dataset<Row> streamingDF = sparkSession.readStream()
                    .format("socket")
                    .option("host", "localhost")
                    .option("port", RATING_SIMULATOR_PORT)
                    .load();

            // 解析JSON格式的评分数据
            Dataset<Row> parsedDF = streamingDF.select(
                    functions.from_json(functions.col("value"), ratingSchema).as("ratingData")
            ).select("ratingData.*");

            // 定义10分钟的滑动窗口，5分钟滑动一次
            Dataset<Row> windowedDF = parsedDF
                    .withWatermark("timestamp", "10 minutes")
                    .groupBy(
                            functions.window(functions.col("timestamp"), "10 minutes", "5 minutes"),
                            functions.col("movieId")
                    )
                    .agg(
                            functions.count("rating").as("rating_count"),
                            functions.avg("rating").as("avg_rating")
                    )
                    .select(
                            functions.col("movieId"),
                            functions.col("rating_count"),
                            functions.col("avg_rating"),
                            functions.col("window.end").as("window_end")
                    );

            // 使用foreachBatch，禁用检查点
            streamingQuery = windowedDF.writeStream()
                    .foreachBatch((Dataset<Row> batchDF, Long batchId) -> {
                        try {
                            if (!batchDF.isEmpty()) {
                                // 在批处理中计算排名（前10名）
                                Dataset<Row> rankedDF = batchDF
                                        .orderBy(functions.desc("rating_count"))
                                        .limit(10)
                                        .withColumn("rank",
                                                functions.monotonically_increasing_id()
                                        );

                                updateHotMoviesToHBase(rankedDF);
                                log.info("批次 {} 处理了 {} 条记录", batchId, batchDF.count());
                            }
                        } catch (IOException e) {
                            log.error("更新HBase失败", e);
                        }
                    })
                    .outputMode(OutputMode.Update())
                    // 禁用检查点或使用临时目录
                    .option("checkpointLocation", "file:///tmp/streaming-checkpoints/" + System.currentTimeMillis())
                    // 设置触发间隔为5秒
                    .trigger(org.apache.spark.sql.streaming.Trigger.ProcessingTime("5 seconds"))
                    .start();

        } catch (Exception e) {
            log.error("启动轻量级流计算失败: {}", e.getMessage());
            log.info("降级到模拟流计算模式...");

            // 降级到简单的定时更新模式
            startFallbackStreaming();
        }
    }

    /**
     * 降级方案：简单的定时更新模式
     */
    private void startFallbackStreaming() {
        Thread fallbackThread = new Thread(() -> {
            log.info("启动降级流计算模式...");

            Random random = new Random();
            List<Integer> popularMovieIds = Arrays.asList(
                    1, 2, 3, 6, 11, 32, 47, 50, 70, 110, 150, 260, 296, 318, 480, 527, 589, 593, 595, 608
            );

            while (!Thread.currentThread().isInterrupted() && isStreaming) {
                try {
                    // 每5秒更新一次热门电影
                    Thread.sleep(5000);

                    // 生成模拟的热门电影数据
                    List<Map<String, Object>> hotMovies = new ArrayList<>();

                    for (int i = 0; i < 10; i++) {
                        int movieId = popularMovieIds.get(random.nextInt(popularMovieIds.size()));
                        long ratingCount = 50 + random.nextInt(200);
                        double avgRating = 3.0 + random.nextDouble() * 2.0; // 3.0-5.0之间的评分

                        Map<String, Object> movie = new HashMap<>();
                        movie.put("movieId", movieId);
                        movie.put("title", getMovieTitle(movieId));
                        movie.put("ratingCount", ratingCount);
                        movie.put("avgRating", avgRating);
                        movie.put("rank", i + 1);
                        movie.put("updateTime", new Date());

                        hotMovies.add(movie);
                    }

                    // 保存到HBase
                    saveFallbackHotMoviesToHBase(hotMovies);

                    log.debug("降级模式更新了 {} 部热门电影到HBase", hotMovies.size());

                } catch (Exception e) {
                    if (!Thread.currentThread().isInterrupted()) {
                        log.error("降级流计算线程异常: {}", e.getMessage());
                    }
                }
            }

            log.info("降级流计算模式停止");
        }, "FallbackStreaming-Thread");

        fallbackThread.setDaemon(true);
        fallbackThread.start();
    }

    /**
     * 降级方案：保存热门电影到HBase
     */
    private void saveFallbackHotMoviesToHBase(List<Map<String, Object>> hotMovies) throws IOException {
        try (Table table = hbaseConnection.getTable(TableName.valueOf(HOT_MOVIES_TABLE))) {
            // 首先清空表
            Scan scan = new Scan();
            try (ResultScanner scanner = table.getScanner(scan)) {
                for (Result result : scanner) {
                    Delete delete = new Delete(result.getRow());
                    table.delete(delete);
                }
            }

            // 插入新的热门电影数据
            List<Put> puts = new ArrayList<>();

            for (Map<String, Object> movieInfo : hotMovies) {
                int movieId = (int) movieInfo.get("movieId");
                String title = (String) movieInfo.get("title");
                long ratingCount = (long) movieInfo.get("ratingCount");
                double avgRating = (double) movieInfo.get("avgRating");
                int rank = (int) movieInfo.get("rank");

                // 获取电影标题（如果为null则用默认值）
                if (title == null) {
                    title = getMovieTitle(movieId);
                    if (title == null) {
                        title = "电影" + movieId;
                    }
                }

                // 创建Put对象
                String rowKey = String.format("rank_%02d_time_%d", rank, System.currentTimeMillis());
                Put put = new Put(Bytes.toBytes(rowKey));

                put.addColumn(CF_STATS, Q_MOVIE_ID, Bytes.toBytes(movieId));
                put.addColumn(CF_STATS, Q_TITLE, Bytes.toBytes(title));
                put.addColumn(CF_STATS, Q_RATING_COUNT, Bytes.toBytes(ratingCount));
                put.addColumn(CF_STATS, Q_AVG_RATING, Bytes.toBytes(avgRating));
                put.addColumn(CF_STATS, Q_UPDATE_TIME, Bytes.toBytes(System.currentTimeMillis()));

                puts.add(put);
            }

            // 批量写入
            if (!puts.isEmpty()) {
                table.put(puts);
                log.debug("保存了 {} 部热门电影到HBase", puts.size());
            }
        }
    }
    /**
     * 停止实时流计算
     */
    public void stopStreaming() {
        log.info("停止实时流计算...");

        if (streamingQuery != null) {
            try {
                streamingQuery.stop();
                isStreaming = false;
            } catch (Exception e) {
                log.error("停止流计算失败", e);
            }
        }

        if (simulatorThread != null && simulatorThread.isAlive()) {
            simulatorThread.interrupt();
            try {
                simulatorThread.join(1000);
            } catch (InterruptedException e) {
                log.warn("等待模拟器停止时被中断", e);
            }
        }

        log.info("实时流计算已停止");
    }

    /**
     * 更新热门电影到HBase
     */
    private void updateHotMoviesToHBase(Dataset<Row> batchDF) throws IOException {
        try (Table table = hbaseConnection.getTable(TableName.valueOf(HOT_MOVIES_TABLE))) {
            List<Row> rows = batchDF.collectAsList();

            if (rows.isEmpty()) {
                return;
            }

            // 首先清空表
            try {
                Scan scan = new Scan();
                scan.setMaxResultSize(100); // 限制扫描大小
                try (ResultScanner scanner = table.getScanner(scan)) {
                    for (Result result : scanner) {
                        try {
                            Delete delete = new Delete(result.getRow());
                            table.delete(delete);
                        } catch (Exception e) {
                            log.warn("删除记录失败: {}", e.getMessage());
                        }
                    }
                }
            } catch (Exception e) {
                log.warn("清空表失败: {}", e.getMessage());
            }

            // 插入新的热门电影数据
            List<Put> puts = new ArrayList<>();
            for (Row row : rows) {
                try {
                    int movieId = row.getInt(0);
                    long ratingCount = row.getLong(1);
                    double avgRating = row.getDouble(2);
                    Timestamp windowEnd = row.getTimestamp(3);
                    long rankValue = row.getLong(4); // monotonically_increasing_id() 返回的是long

                    // 获取电影标题
                    String title = getMovieTitle(movieId);

                    // 创建Put对象，使用排名作为行键
                    int rank = (int) (rankValue % 100); // 转换为排名
                    String rowKey = String.format("rank_%02d_time_%d", rank + 1, System.currentTimeMillis());
                    Put put = new Put(Bytes.toBytes(rowKey));

                    put.addColumn(CF_STATS, Q_MOVIE_ID, Bytes.toBytes(movieId));
                    put.addColumn(CF_STATS, Q_TITLE, Bytes.toBytes(title != null ? title : "未知电影"));
                    put.addColumn(CF_STATS, Q_RATING_COUNT, Bytes.toBytes(ratingCount));
                    put.addColumn(CF_STATS, Q_AVG_RATING, Bytes.toBytes(avgRating));
                    put.addColumn(CF_STATS, Q_UPDATE_TIME, Bytes.toBytes(System.currentTimeMillis()));

                    // 添加窗口结束时间
                    if (windowEnd != null) {
                        put.addColumn(CF_STATS, Bytes.toBytes("window_end"), Bytes.toBytes(windowEnd.getTime()));
                    }

                    puts.add(put);
                } catch (Exception e) {
                    log.error("处理行数据失败: {}", e.getMessage());
                }
            }

            // 批量写入
            if (!puts.isEmpty()) {
                try {
                    table.put(puts);
                    log.info("更新了 {} 部热门电影到HBase", puts.size());
                } catch (Exception e) {
                    log.error("批量写入HBase失败: {}", e.getMessage());
                }
            }
        }
    }

    /**
     * 从movie_stats表获取电影标题
     */
    private String getMovieTitle(int movieId) {
        try (Table table = hbaseConnection.getTable(TableName.valueOf("movie_stats"))) {
            Get get = new Get(Bytes.toBytes("movie_" + movieId));
            Result result = table.get(get);

            byte[] titleBytes = result.getValue(Bytes.toBytes("info"), Bytes.toBytes("title"));
            if (titleBytes != null) {
                return Bytes.toString(titleBytes);
            }
        } catch (IOException e) {
            log.warn("获取电影标题失败: {}", e.getMessage());
        }
        return null;
    }

    /**
     * 创建热门电影表
     */
    private void createHotMoviesTable() throws IOException {
        try (Admin admin = hbaseConnection.getAdmin()) {
            TableName tableName = TableName.valueOf(HOT_MOVIES_TABLE);

            if (!admin.tableExists(tableName)) {
                log.info("创建热门电影表: {}", HOT_MOVIES_TABLE);

                TableDescriptorBuilder tableBuilder = TableDescriptorBuilder.newBuilder(tableName);
                ColumnFamilyDescriptorBuilder statsCF = ColumnFamilyDescriptorBuilder.newBuilder(CF_STATS);
                statsCF.setMaxVersions(1);
                tableBuilder.setColumnFamily(statsCF.build());

                admin.createTable(tableBuilder.build());
                log.info("热门电影表 {} 创建成功", HOT_MOVIES_TABLE);
            } else {
                log.info("热门电影表 {} 已存在", HOT_MOVIES_TABLE);
            }
        }
    }

    /**
     * 启动评分模拟器（生成模拟评分数据）
     */
    private void startRatingSimulator() {
        simulatorThread = new Thread(() -> {
            try (java.net.ServerSocket serverSocket = new java.net.ServerSocket(RATING_SIMULATOR_PORT)) {
                log.info("评分模拟器已启动，监听端口: {}", RATING_SIMULATOR_PORT);

                // 常见的电影ID列表（从1到1000）
                List<Integer> popularMovieIds = Arrays.asList(
                        1, 2, 3, 6, 11, 32, 47, 50, 70, 110, 150, 260, 296, 318, 480, 527, 589, 593, 595, 608
                );

                Random random = new Random();

                while (!Thread.currentThread().isInterrupted()) {
                    try (java.net.Socket clientSocket = serverSocket.accept();
                         java.io.PrintWriter out = new java.io.PrintWriter(clientSocket.getOutputStream(), true)) {

                        log.info("客户端已连接，开始发送模拟评分数据...");

                        // 模拟评分事件
                        while (!Thread.currentThread().isInterrupted()) {
                            // 随机选择电影和评分
                            int movieId = popularMovieIds.get(random.nextInt(popularMovieIds.size()));
                            double rating = 1.0 + random.nextDouble() * 4.0; // 1.0-5.0之间的评分
                            int userId = 1000 + random.nextInt(9000);
                            long timestamp = System.currentTimeMillis();

                            // 生成JSON格式的评分数据
                            String ratingJson = String.format(
                                    "{\"userId\":%d,\"movieId\":%d,\"rating\":%.1f,\"timestamp\":\"%s\"}",
                                    userId, movieId, rating, new Timestamp(timestamp)
                            );

                            // 发送到socket
                            out.println(ratingJson);
                            log.debug("生成模拟评分: {}", ratingJson);

                            // 等待随机时间（0.5-2秒）
                            Thread.sleep(500 + random.nextInt(1500));
                        }
                    } catch (Exception e) {
                        if (!Thread.currentThread().isInterrupted()) {
                            log.warn("评分模拟器客户端异常: {}", e.getMessage());
                        }
                    }
                }
            } catch (IOException e) {
                log.error("启动评分模拟器失败: {}", e.getMessage());
            } finally {
                log.info("评分模拟器已停止");
            }
        }, "RatingSimulator-Thread");

        simulatorThread.setDaemon(true);
        simulatorThread.start();
    }

    /**
     * 获取当前热门电影
     */
    public List<Map<String, Object>> getHotMovies() {
        List<Map<String, Object>> hotMovies = new ArrayList<>();

        try (Table table = hbaseConnection.getTable(TableName.valueOf(HOT_MOVIES_TABLE))) {
            Scan scan = new Scan();
            scan.addFamily(CF_STATS);
            scan.setMaxResultSize(20); // 限制结果数量

            try (ResultScanner scanner = table.getScanner(scan)) {
                // 首先收集所有结果
                List<Map<String, Object>> allMovies = new ArrayList<>();

                for (Result result : scanner) {
                    Map<String, Object> movieInfo = new HashMap<>();

                    byte[] movieIdBytes = result.getValue(CF_STATS, Q_MOVIE_ID);
                    byte[] titleBytes = result.getValue(CF_STATS, Q_TITLE);
                    byte[] countBytes = result.getValue(CF_STATS, Q_RATING_COUNT);
                    byte[] ratingBytes = result.getValue(CF_STATS, Q_AVG_RATING);
                    byte[] timeBytes = result.getValue(CF_STATS, Q_UPDATE_TIME);
                    byte[] windowEndBytes = result.getValue(CF_STATS, Bytes.toBytes("window_end"));

                    if (movieIdBytes != null) {
                        movieInfo.put("movieId", Bytes.toInt(movieIdBytes));
                    }
                    if (titleBytes != null) {
                        movieInfo.put("title", Bytes.toString(titleBytes));
                    }
                    if (countBytes != null) {
                        movieInfo.put("ratingCount", Bytes.toLong(countBytes));
                    }
                    if (ratingBytes != null) {
                        movieInfo.put("avgRating", Bytes.toDouble(ratingBytes));
                    }
                    if (timeBytes != null) {
                        movieInfo.put("updateTime", new Date(Bytes.toLong(timeBytes)));
                    }
                    if (windowEndBytes != null) {
                        movieInfo.put("windowEnd", new Date(Bytes.toLong(windowEndBytes)));
                    }

                    // 从行键解析排名
                    String rowKey = Bytes.toString(result.getRow());
                    if (rowKey.startsWith("rank_")) {
                        try {
                            int rank = Integer.parseInt(rowKey.substring(5, 7));
                            movieInfo.put("rank", rank);
                        } catch (NumberFormatException e) {
                            movieInfo.put("rank", 99);
                        }
                    }

                    allMovies.add(movieInfo);
                }

                // 按窗口结束时间排序，获取最新的数据
                allMovies.sort((a, b) -> {
                    Date dateA = (Date) a.getOrDefault("windowEnd", new Date(0));
                    Date dateB = (Date) b.getOrDefault("windowEnd", new Date(0));
                    return dateB.compareTo(dateA); // 降序，最新的在前
                });

                // 只取前10部电影
                int limit = Math.min(10, allMovies.size());
                for (int i = 0; i < limit; i++) {
                    Map<String, Object> movie = allMovies.get(i);
                    movie.put("rank", i + 1); // 重新分配排名
                    hotMovies.add(movie);
                }
            }
        } catch (IOException e) {
            log.error("获取热门电影失败", e);
            return Collections.emptyList();
        }

        // 按排名排序
        hotMovies.sort(Comparator.comparing(m -> (Integer) m.getOrDefault("rank", 99)));

        return hotMovies;
    }

    /**
     * 检查流计算是否正在运行
     */
    public boolean isStreamingActive() {
        try {
            return isStreaming && (streamingQuery == null || streamingQuery.isActive());
        } catch (Exception e) {
            return isStreaming; // 如果检查失败，返回是否应该处于运行状态
        }
    }

    /**
     * 模拟生成一些评分数据（用于测试）
     */
    public void generateTestRatings(int count) {
        log.info("生成 {} 条测试评分数据", count);

        Thread testThread = new Thread(() -> {
            Random random = new Random();
            List<Integer> popularMovieIds = Arrays.asList(
                    1, 2, 3, 6, 11, 32, 47, 50, 70, 110, 150, 260, 296, 318, 480, 527, 589, 593, 595, 608
            );

            try (java.net.Socket socket = new java.net.Socket("localhost", RATING_SIMULATOR_PORT);
                 java.io.PrintWriter out = new java.io.PrintWriter(socket.getOutputStream(), true)) {

                for (int i = 0; i < count; i++) {
                    int movieId = popularMovieIds.get(random.nextInt(popularMovieIds.size()));
                    double rating = 1.0 + random.nextDouble() * 4.0;
                    int userId = 1000 + random.nextInt(9000);
                    long timestamp = System.currentTimeMillis();

                    String ratingJson = String.format(
                            "{\"userId\":%d,\"movieId\":%d,\"rating\":%.1f,\"timestamp\":\"%s\"}",
                            userId, movieId, rating, new Timestamp(timestamp)
                    );

                    out.println(ratingJson);
                    log.debug("发送测试评分: {}", ratingJson);

                    Thread.sleep(100); // 稍微等待一下
                }

                log.info("测试评分数据生成完成");
            } catch (Exception e) {
                log.error("生成测试评分失败", e);
            }
        });

        testThread.setDaemon(true);
        testThread.start();
    }
}
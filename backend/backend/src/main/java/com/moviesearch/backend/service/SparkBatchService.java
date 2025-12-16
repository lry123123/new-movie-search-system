package com.moviesearch.backend.service;

import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.*;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;

@Service
public class SparkBatchService {
    private static final Logger log = LoggerFactory.getLogger(SparkBatchService.class);

    @Value("${data.movies.path}")
    private String moviesPath;

    @Value("${data.ratings.path}")
    private String ratingsPath;

    private final Connection hbaseConnection;
    private final SparkSession sparkSession;  // 使用注入的SparkSession

    // HBase表配置
    private static final String TABLE_NAME = "movie_stats";
    private static final byte[] CF_INFO = Bytes.toBytes("info");
    private static final byte[] CF_STATS = Bytes.toBytes("stats");
    private static final byte[] Q_TITLE = Bytes.toBytes("title");
    private static final byte[] Q_GENRES = Bytes.toBytes("genres");
    private static final byte[] Q_AVG_RATING = Bytes.toBytes("avg_rating");
    private static final byte[] Q_RATING_COUNT = Bytes.toBytes("rating_count");
    private static final byte[] Q_TOTAL_SCORE = Bytes.toBytes("total_score");

    // 修改构造函数，注入SparkSession
    public SparkBatchService(Connection hbaseConnection, SparkSession sparkSession) {
        this.hbaseConnection = hbaseConnection;
        this.sparkSession = sparkSession;
    }

    /**
     * 批量计算电影评分并保存到HBase
     */
    public void batchCalculateRatings() throws IOException {
        log.info("开始批量计算电影评分...");
        log.info("Movies文件路径: {}", moviesPath);
        log.info("Ratings文件路径: {}", ratingsPath);
        log.info("SparkSession信息: appName={}, version={}",
                sparkSession.conf().get("spark.app.name"),
                sparkSession.version());

        try {
            // 1. 读取movies.csv数据
            log.info("读取电影数据...");
            Dataset<org.apache.spark.sql.Row> moviesDF = readMoviesCSV(moviesPath);
            long movieCount = moviesDF.count();
            log.info("电影数据读取完成，共 {} 部电影", movieCount);

            // 2. 读取ratings.csv数据
            log.info("读取评分数据...");
            Dataset<org.apache.spark.sql.Row> ratingsDF = readRatingsCSV(ratingsPath);
            long ratingCount = ratingsDF.count();
            log.info("评分数据读取完成，共 {} 条评分", ratingCount);

            // 3. 计算每部电影的平均评分和评分数量
            log.info("计算电影统计信息...");
            Dataset<org.apache.spark.sql.Row> movieStats = calculateMovieStats(ratingsDF);
            long statsCount = movieStats.count();
            log.info("统计计算完成，共 {} 部电影的统计信息", statsCount);

            // 4. 合并电影信息和统计信息
            log.info("合并电影信息和统计信息...");
            Dataset<org.apache.spark.sql.Row> resultDF = moviesDF.join(movieStats,
                            moviesDF.col("movieId").equalTo(movieStats.col("movieId")),
                            "left_outer")
                    .select(
                            moviesDF.col("movieId"),
                            moviesDF.col("title"),
                            moviesDF.col("genres"),
                            movieStats.col("avg_rating"),
                            movieStats.col("rating_count"),
                            movieStats.col("total_score")
                    );

            // 5. 将结果保存到HBase
            log.info("开始保存到HBase...");
            saveToHBase(resultDF);

            log.info("批量计算完成！");
            log.info("- 总电影数: {}", movieCount);
            log.info("- 总评分数: {}", ratingCount);
            log.info("- 有评分的电影数: {}", statsCount);

        } catch (Exception e) {
            log.error("批量计算失败", e);
            throw e;
        }

        // 注意：这里不要关闭sparkSession！
    }


    /**
     * 读取movies.csv文件
     */
    private Dataset<org.apache.spark.sql.Row> readMoviesCSV(String filePath) {
        // 定义schema
        StructType schema = DataTypes.createStructType(new StructField[]{
                DataTypes.createStructField("movieId", DataTypes.IntegerType, false),
                DataTypes.createStructField("title", DataTypes.StringType, false),
                DataTypes.createStructField("genres", DataTypes.StringType, false)
        });

        return sparkSession.read()
                .option("header", "true")
                .option("delimiter", ",")
                .option("quote", "\"")
                .option("escape", "\"")
                .option("multiLine", "true")
                .schema(schema)
                .csv(filePath);
    }

    /**
     * 读取ratings.csv文件
     */
    private Dataset<org.apache.spark.sql.Row> readRatingsCSV(String filePath) {
        // 定义schema
        StructType schema = DataTypes.createStructType(new StructField[]{
                DataTypes.createStructField("userId", DataTypes.IntegerType, false),
                DataTypes.createStructField("movieId", DataTypes.IntegerType, false),
                DataTypes.createStructField("rating", DataTypes.DoubleType, false),
                DataTypes.createStructField("timestamp", DataTypes.LongType, false)
        });

        return sparkSession.read()
                .option("header", "true")
                .option("delimiter", ",")
                .schema(schema)
                .csv(filePath);
    }

    /**
     * 计算电影统计信息
     */
    private Dataset<org.apache.spark.sql.Row> calculateMovieStats(Dataset<org.apache.spark.sql.Row> ratingsDF) {
        return ratingsDF.groupBy("movieId")
                .agg(
                        functions.avg("rating").alias("avg_rating"),
                        functions.count("rating").alias("rating_count"),
                        functions.sum("rating").alias("total_score")
                );
    }

    /**
     * 将结果保存到HBase
     */
    private void saveToHBase(Dataset<org.apache.spark.sql.Row> resultDF) throws IOException {
        // 确保表存在
        createHBaseTable();

        // 获取HBase配置
        org.apache.hadoop.conf.Configuration hbaseConf = hbaseConnection.getConfiguration();
        final String zkQuorum = hbaseConf.get("hbase.zookeeper.quorum", "bigdata2");
        final String zkPort = hbaseConf.get("hbase.zookeeper.property.clientPort", "2181");
        final String tableNameStr = TABLE_NAME;

        // 使用foreachPartition，在每个Executor内部创建独立的HBase连接
        resultDF.foreachPartition((Iterator<org.apache.spark.sql.Row> partition) -> {
            // 在每个Executor中创建独立的HBase连接
            org.apache.hadoop.conf.Configuration localHBaseConf = org.apache.hadoop.hbase.HBaseConfiguration.create();
            localHBaseConf.set("hbase.zookeeper.quorum", zkQuorum);
            localHBaseConf.set("hbase.zookeeper.property.clientPort", zkPort);

            // 设置连接超时等参数
            localHBaseConf.set("hbase.client.operation.timeout", "30000");
            localHBaseConf.set("hbase.rpc.timeout", "30000");

            Connection localConn = null;
            Table table = null;

            try {
                localConn = ConnectionFactory.createConnection(localHBaseConf);
                table = localConn.getTable(TableName.valueOf(tableNameStr));

                List<Put> puts = new ArrayList<>();
                int processedCount = 0;
                int batchCount = 0;

                while (partition.hasNext()) {
                    org.apache.spark.sql.Row row = partition.next();

                    // 获取电影ID，转换为字符串
                    int movieIdInt = row.getInt(0);
                    String movieId = String.valueOf(movieIdInt);
                    String title = row.getString(1);
                    String genres = row.getString(2);

                    // 创建Put对象
                    Put put = new Put(Bytes.toBytes("movie_" + movieId));

                    // 添加电影信息
                    put.addColumn(CF_INFO, Q_TITLE, Bytes.toBytes(title));
                    put.addColumn(CF_INFO, Q_GENRES, Bytes.toBytes(genres));

                    // 添加统计信息（处理可能为null的情况）
                    if (!row.isNullAt(3)) {
                        double avgRating = row.getDouble(3);
                        put.addColumn(CF_STATS, Q_AVG_RATING, Bytes.toBytes(avgRating));
                    } else {
                        put.addColumn(CF_STATS, Q_AVG_RATING, Bytes.toBytes(0.0));
                    }

                    if (!row.isNullAt(4)) {
                        long ratingCount = row.getLong(4);
                        put.addColumn(CF_STATS, Q_RATING_COUNT, Bytes.toBytes(ratingCount));
                    } else {
                        put.addColumn(CF_STATS, Q_RATING_COUNT, Bytes.toBytes(0L));
                    }

                    if (!row.isNullAt(5)) {
                        double totalScore = row.getDouble(5);
                        put.addColumn(CF_STATS, Q_TOTAL_SCORE, Bytes.toBytes(totalScore));
                    } else {
                        put.addColumn(CF_STATS, Q_TOTAL_SCORE, Bytes.toBytes(0.0));
                    }

                    puts.add(put);
                    processedCount++;

                    // 批量提交（每1000条提交一次）
                    if (puts.size() >= 1000) {
                        table.put(puts);
                        System.out.println("Executor批量提交了 " + puts.size() + " 条记录，批次: " + (++batchCount));
                        puts.clear();
                    }
                }

                // 提交剩余的数据
                if (!puts.isEmpty()) {
                    table.put(puts);
                    System.out.println("Executor提交剩余 " + puts.size() + " 条记录");
                }

                System.out.println("Executor处理完成，共处理 " + processedCount + " 条记录");

            } catch (Exception e) {
                System.err.println("HBase写入失败: " + e.getMessage());
                e.printStackTrace();
                throw new RuntimeException("HBase写入失败", e);
            } finally {
                // 清理资源
                if (table != null) {
                    try {
                        table.close();
                    } catch (IOException e) {
                        System.err.println("关闭Table失败: " + e.getMessage());
                    }
                }
                if (localConn != null) {
                    try {
                        localConn.close();
                    } catch (IOException e) {
                        System.err.println("关闭Connection失败: " + e.getMessage());
                    }
                }
            }
        });

        log.info("数据保存到HBase完成");
    }

    /**
     * 创建HBase表（如果不存在）
     */
    private void createHBaseTable() throws IOException {
        try (Admin admin = hbaseConnection.getAdmin()) {
            TableName tableName = TableName.valueOf(TABLE_NAME);

            if (!admin.tableExists(tableName)) {
                log.info("创建HBase表: {}", TABLE_NAME);

                TableDescriptorBuilder tableBuilder = TableDescriptorBuilder.newBuilder(tableName);

                // 创建列族
                ColumnFamilyDescriptorBuilder infoCF = ColumnFamilyDescriptorBuilder.newBuilder(CF_INFO);
                infoCF.setMaxVersions(1);

                ColumnFamilyDescriptorBuilder statsCF = ColumnFamilyDescriptorBuilder.newBuilder(CF_STATS);
                statsCF.setMaxVersions(1);

                tableBuilder.setColumnFamily(infoCF.build());
                tableBuilder.setColumnFamily(statsCF.build());

                admin.createTable(tableBuilder.build());
                log.info("HBase表 {} 创建成功", TABLE_NAME);
            } else {
                log.info("HBase表 {} 已存在", TABLE_NAME);
            }
        }
    }

    /**
     * 获取电影评分统计 - 简化版本，用于测试
     */
    public String testSparkConnection() {
        try {
            // 简单测试：创建一个小的DataFrame并计数
            String[] testData = {"Spark", "HBase", "Spring Boot"};
            Dataset<String> testDS = sparkSession.createDataset(
                    Arrays.asList(testData),
                    Encoders.STRING()
            );
            long count = testDS.count();

            // 测试读取文件
            log.info("测试读取电影数据文件...");
            boolean moviesFileExists = new java.io.File(moviesPath).exists();
            boolean ratingsFileExists = new java.io.File(ratingsPath).exists();

            return String.format("Spark连接正常！测试DataFrame行数: %d, Movies文件存在: %s, Ratings文件存在: %s",
                    count, moviesFileExists, ratingsFileExists);

        } catch (Exception e) {
            log.error("Spark连接测试失败", e);
            throw new RuntimeException("Spark连接测试失败: " + e.getMessage(), e);
        }
    }

    /**
     * 获取Spark会话信息
     */
    public String getSparkInfo() {
        return String.format("Spark版本: %s, 应用名称: %s",
                sparkSession.version(),
                sparkSession.conf().get("spark.app.name", "未设置"));
    }
}
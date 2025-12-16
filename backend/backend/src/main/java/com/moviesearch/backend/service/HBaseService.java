package com.moviesearch.backend.service;

import com.moviesearch.backend.model.Movie;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

@Service
public class
HBaseService {
    private static final Logger log = LoggerFactory.getLogger(HBaseService.class);

    @Autowired
    private Connection connection;

    private static final String TABLE_NAME = "movie_stats";
    private static final byte[] CF_INFO = Bytes.toBytes("info");
    private static final byte[] CF_STATS = Bytes.toBytes("stats");

    private static final byte[] Q_TITLE = Bytes.toBytes("title");
    private static final byte[] Q_GENRES = Bytes.toBytes("genres");
    private static final byte[] Q_AVG_RATING = Bytes.toBytes("avg_rating");
    private static final byte[] Q_RATING_COUNT = Bytes.toBytes("rating_count");

    public List<Movie> searchMoviesByTitle(String title) throws IOException {
        log.info("搜索电影: {}", title);
        List<Movie> movies = new ArrayList<>();

        try (Table table = connection.getTable(TableName.valueOf(TABLE_NAME))) {
            Scan scan = new Scan();
            scan.addFamily(CF_INFO);
            scan.addFamily(CF_STATS);  // 确保也扫描统计信息

            ResultScanner scanner = table.getScanner(scan);

            for (Result result : scanner) {
                String rowKey = Bytes.toString(result.getRow());

                if (rowKey.startsWith("movie_")) {
                    byte[] titleBytes = result.getValue(CF_INFO, Q_TITLE);
                    if (titleBytes != null) {
                        String movieTitle = Bytes.toString(titleBytes);

                        if (movieTitle.toLowerCase().contains(title.toLowerCase())) {
                            Movie movie = new Movie();

                            String movieId = rowKey.substring(6);
                            movie.setMovieId(movieId);
                            movie.setTitle(movieTitle);

                            // 获取类型
                            byte[] genresBytes = result.getValue(CF_INFO, Q_GENRES);
                            if (genresBytes != null) {
                                movie.setGenres(Bytes.toString(genresBytes));
                            }

                            // 获取平均评分
                            byte[] avgRatingBytes = result.getValue(CF_STATS, Q_AVG_RATING);
                            if (avgRatingBytes != null) {
                                double avgRating = Bytes.toDouble(avgRatingBytes);
                                movie.setAverageRating(Math.round(avgRating * 10.0) / 10.0); // 保留1位小数
                            } else {
                                movie.setAverageRating(0.0); // 默认值
                            }

                            // 获取评分数量
                            byte[] ratingCountBytes = result.getValue(CF_STATS, Q_RATING_COUNT);
                            if (ratingCountBytes != null) {
                                movie.setRatingCount(Bytes.toInt(ratingCountBytes));
                            } else {
                                movie.setRatingCount(0); // 默认值
                            }

                            movies.add(movie);
                        }
                    }
                }
            }
        }

        log.info("找到 {} 部电影", movies.size());
        return movies;
    }

    public void createTable() throws IOException {
        try (Admin admin = connection.getAdmin()) {
            TableName tableName = TableName.valueOf(TABLE_NAME);
            if (admin.tableExists(tableName)) {
                log.info("HBase表 {} 已存在", TABLE_NAME);
            } else {
                log.warn("HBase表 {} 不存在，将在批量计算时创建", TABLE_NAME);
            }
        }
    }
}
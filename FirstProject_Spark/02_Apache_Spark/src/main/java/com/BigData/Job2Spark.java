
package com.BigData;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.*;

public class Job2Spark {

    public static void main(String[] args) {

        if (args.length != 2) {
            System.err.println("Uso: Job2Spark <input> <output>");
            System.exit(1);
        }

        long startTime = System.currentTimeMillis();

        SparkSession spark = SparkSession.builder()
                .appName("Job2Spark")
                .getOrCreate();

        Dataset<Row> videos = spark.read()
                .option("header", "true")
                .option("multiLine", "true")
                .option("escape", "\"")
                .csv(args[0]);

        Dataset<Row> risultati = videos
                .groupBy("channel_title")
                .count()
                .orderBy(
                        col("count").desc(),
                        col("channel_title").asc()
                )
                .limit(5);

        Dataset<Row> output = risultati.select(
                concat_ws("\t",
                        col("channel_title"),
                        col("count").cast("string")
                ).alias("value")
        );

        output.coalesce(1)
                .write()
                .mode("errorifexists")
                .text(args[1]);

        long endTime = System.currentTimeMillis();

        System.out.println("Tempo di esecuzione: "
                + (endTime - startTime) + " millisecondi");

        spark.stop();
    }
}

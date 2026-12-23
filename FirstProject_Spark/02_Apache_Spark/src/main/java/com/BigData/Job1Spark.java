
package com.BigData;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.col;

public class Job1Spark {

    public static void main(String[] args) {

        if (args.length != 2) {
            System.err.println("Uso: Job1Spark <input> <output>");
            System.exit(1);
        }

        long startTime = System.currentTimeMillis();

        SparkSession spark = SparkSession.builder()
                .appName("Job1Spark")
                .getOrCreate();

        // Lettura dei file CSV
        Dataset<Row> videos = spark.read()
                .option("header", "true")
                .option("multiLine", "true")
                .option("escape", "\"")
                .csv(args[0]);

        // Selezione dei video con dislikes > likes
           Dataset<Row> risultati = videos
        .filter(col("dislikes").cast("long")
                .gt(col("likes").cast("long")))
        .select(col("title"))
        .distinct();


        // Salvataggio dei titoli
        risultati.write()
                .mode("errorifexists")
                .text(args[1]);

        long endTime = System.currentTimeMillis();

        System.out.println("Tempo di esecuzione: "
                + (endTime - startTime) + " millisecondi");

        spark.stop();
    }
}


package com.BigData;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.TreeSet;
import java.util.Set;
import java.util.List;

import static org.apache.spark.sql.functions.*;

public class Job3Spark {

    public static void main(String[] args) throws Exception {

        if (args.length != 2) {
            System.err.println("Uso: Job3Spark <input_dir> <output_path>");
            System.exit(1);
        }

        long startTime = System.currentTimeMillis();

        SparkSession spark = SparkSession.builder()
                .appName("Job3Spark")
                .getOrCreate();

        try {
            Path inputDir = new Path(args[0]);
            FileSystem fs = inputDir.getFileSystem(
                    spark.sparkContext().hadoopConfiguration());

            List<String> csvPaths = new ArrayList<>();
            List<String> jsonPaths = new ArrayList<>();

            Set<String> videoRegions = new TreeSet<>();
            Set<String> categoryRegions = new TreeSet<>();
            for (FileStatus status : fs.listStatus(inputDir)) {
                if (!status.isFile()) continue;
                String name = status.getPath().getName();
                if (name.matches("[A-Z]{2}videos[.]csv")) {
                    csvPaths.add(status.getPath().toString());
                    videoRegions.add(name.substring(0, 2));
                } else if (name.matches("[A-Z]{2}_category_id[.]json")) {
                    jsonPaths.add(status.getPath().toString());
                    categoryRegions.add(name.substring(0, 2));
                }
            }
            if (videoRegions.isEmpty() || !videoRegions.equals(categoryRegions)) {
                throw new IllegalArgumentException(
                    "Serve una coppia CSV/JSON per Paese. CSV " + videoRegions
                    + ", JSON " + categoryRegions);
            }

            String[] csvFiles = csvPaths.toArray(new String[0]);
            String[] jsonFiles = jsonPaths.toArray(new String[0]);
            Arrays.sort(csvFiles);
            Arrays.sort(jsonFiles);

            // Lettura dei CSV
            Dataset<Row> videos = spark.read()
                    .option("header", "true")
                    .option("multiLine", "true")
                    .option("escape", "\"")
                    .csv(csvFiles)
                    .withColumn("region", regexp_extract(input_file_name(),
                            "([A-Z]{2})videos[.]csv$", 1));

            // Lettura dei JSON
            Dataset<Row> json = spark.read()
                    .option("multiLine", "true")
                    .json(jsonFiles)
                    .withColumn("region", regexp_extract(input_file_name(),
                            "([A-Z]{2})_category_id[.]json$", 1));

            // Estrazione ID e nome categoria
            Dataset<Row> categories = json
                    .withColumn("item", explode(col("items")))
                    .select(
                        col("region"),
                        col("item.id").cast("int").alias("category_id"),
                        col("item.snippet.title").alias("category_name")
                    )
                    .dropDuplicates("region", "category_id", "category_name");

            // Associazione tra categorie e visualizzazioni
            Dataset<Row> validVideos = videos
                    .withColumn("category_id",
                        col("category_id").cast("int"))
                    .withColumn("views",
                        col("views").cast("long"))
                    .filter(
                        col("category_id").geq(0)
                        .and(col("views").geq(0))
                    );

            // Media delle visualizzazioni per categoria
            Dataset<Row> result = validVideos
                    // Un ID assente dal JSON locale resta escluso dalla media.
                    .join(categories, new String[]{"region", "category_id"}, "inner")
                    .groupBy("category_name")
                    .agg(avg("views").alias("average_views"))
                    .orderBy(
                        col("average_views").desc(),
                        col("category_name").asc()
                    )
                    .limit(1);

            // Salvataggio del risultato
            Dataset<Row> output = result.select(
                    concat_ws("\t",
                        col("category_name"),
                        col("average_views").cast("string")
                    ).alias("value")
            );

            output.coalesce(1)
                    .write()
                    .mode("errorifexists")
                    .text(args[1]);

            long endTime = System.currentTimeMillis();

            System.out.println(
                "Tempo di esecuzione: " +
                (endTime - startTime) +
                " millisecondi"
            );

        } finally {
            spark.stop();
        }
    }
}

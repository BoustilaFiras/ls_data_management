import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, sum as spark_sum, max as spark_max
from tqdm import tqdm

def parse_neighbors(urls):
    """Parses a URLs pair string into (url, neighbor)."""
    parts = urls.split()
    return parts[0], parts[2]

def main(input_path, iterations, partitioning):
    spark = SparkSession.builder.appName("pagerank_pysparkdf").getOrCreate()
    sc = spark.sparkContext

    # Load data and prepare the DataFrame
    lines = sc.textFile(input_path)
    edges = lines.map(parse_neighbors).distinct()
    links = spark.createDataFrame(edges, ["url", "neighbor"]).cache()

    # Apply partitioning based on the configuration
    if partitioning == "by_url":
        links = links.repartitionByRange("url")  # Partition by URL to reduce shuffle
        print("Partitioned by URL")
    else:
        links = links.repartition(2)  # Default partitioning
        print("Default partitioning")

    # Initialize ranks DataFrame with initial rank of 1.0 for each URL
    ranks = links.select("url").distinct().withColumn("rank", lit(1.0))

    # Use tqdm for the progress bar
    for iteration in tqdm(range(int(iterations)), desc="Iterations", unit="iter"):
        # Compute contributions to neighbors' ranks
        contribs = links.join(ranks, on="url", how="inner") \
                        .withColumn("contrib", col("rank") / lit(links.filter(col("url") == col("neighbor")).count()))

        # Sum contributions by neighbor and apply damping factor
        new_ranks = contribs.groupBy("neighbor").agg(spark_sum("contrib").alias("rank")) \
                            .withColumn("rank", col("rank") * 0.85 + 0.15)

        # Update ranks for the next iteration
        ranks = new_ranks.withColumnRenamed("neighbor", "url")

    # Display only 5 ranks at the end
    print("Final ranks (5 random URLs):")
    ranks.show(5, truncate=False)

    # Compute and display the URL with the highest rank
    max_rank_row = ranks.orderBy(col("rank").desc()).limit(1).collect()[0]
    print(f"The URL with the highest rank: {max_rank_row['url']} with rank {max_rank_row['rank']}")

    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) != 4:
        print("Usage: pagerank_pysparkdf.py <input_path> <iterations> <partitioning>")
        sys.exit(-1)
    input_path = sys.argv[1]
    iterations = sys.argv[2]
    partitioning = sys.argv[3]
    main(input_path, iterations, partitioning)


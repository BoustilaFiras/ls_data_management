import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

def parse_neighbors(urls):
    """Parses a URLs pair string into (url, neighbor)."""
    parts = urls.split()
    return parts[0], parts[2]
def main(input_path, iterations, output_path, partitioning):
    spark = SparkSession.builder.appName("pagerank_pysparkdf").getOrCreate()
    sc = spark.sparkContext

    # Load data and prepare the DataFrame
    lines = sc.textFile(input_path)
    edges = lines.map(parse_neighbors).distinct()
    links = spark.createDataFrame(edges, ["url", "neighbor"]).cache()

    # Apply partitioning based on the configuration
    if partitioning == "by_url":
        links = links.repartitionByRange("url")
        print("Partitioned by URL")
    else:
        links = links.repartition(4)
        print("Default partitioning")

    # Initialize ranks DataFrame with initial rank of 1.0 for each URL
    ranks = links.select("url").distinct().withColumn("rank", lit(1.0))

    for iteration in range(int(iterations)):
        # Compute contributions to neighbors' ranks
        contribs = links.join(ranks, on="url", how="inner") \
                        .withColumn("contrib", col("rank") / lit(links.filter(col("url") == col("neighbor")).count()))

        # Sum contributions by neighbor and apply damping factor
        new_ranks = contribs.groupBy("neighbor").sum("contrib") \
                            .withColumnRenamed("sum(contrib)", "rank") \
                            .withColumn("rank", col("rank") * 0.85 + 0.15)

        # Update ranks for the next iteration
        ranks = new_ranks.withColumnRenamed("neighbor", "url")

    # Save final ranks to output path in GCS
    ranks.write.mode("overwrite").csv(output_path)

    # Get top 10 URLs with the highest PageRank and display them
    top_10_ranks = ranks.orderBy(col("rank").desc()).limit(10)
    top_10_ranks.show()

    # Write the top 10 ranks to a local file for logging
    with open("highest_pagerank02.txt", "a") as f:
        f.write("Top 10 URLs with highest PageRank:\n")
        for row in top_10_ranks.collect():
            f.write(f"URL: {row['url']}, Rank: {row['rank']}\n")

    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) != 5:
        print("Usage: pagerank_pysparkdf.py <input_path> <iterations> <output_path> <partitioning>")
        sys.exit(-1)
    input_path = sys.argv[1]
    iterations = sys.argv[2]
    output_path = sys.argv[3]
    partitioning = sys.argv[4]
    main(input_path, iterations, output_path, partitioning)

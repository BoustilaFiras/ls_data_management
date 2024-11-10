import sys
import re
import time
from pyspark.sql import SparkSession
from operator import add
from typing import Iterable, Tuple

def parseNeighbors(line: str) -> Tuple[str, str]:
    """Parses a line in N-Triples format to extract a tuple (source, destination)."""
    line = line.strip().rstrip('.')
    parts = re.split(r'\s+', line)
    if len(parts) >= 3:
        source = parts[0].strip('<>')
        destination = parts[2].strip('<>')
        return source, destination
    else:
        return '', ''

def computeContribs(urls: Iterable[str], rank: float) -> Iterable[Tuple[str, float]]:
    """Computes URL contributions to the rank of other URLs."""
    num_urls = len(urls)
    for url in urls:
        yield (url, rank / num_urls)

def url_partition(url: str, num_partitions: int) -> int:
    """Partitioning function based on URL hash."""
    return hash(url) % num_partitions

if __name__ == "__main__":
    # Check arguments
    if len(sys.argv) != 6:
        print("Usage: pagerank_rdd.py <file> <iterations> <num_partitions> <use_url_partition> <output_path>", file=sys.stderr)
        sys.exit(-1)

    # Parse arguments
    input_file = sys.argv[1]
    num_iterations = int(sys.argv[2])
    num_partitions = int(sys.argv[3])
    use_url_partition = sys.argv[4].lower() == 'true'  # "true" or "false"
    output_path = sys.argv[5]

    # Initialize SparkSession
    spark = SparkSession.builder.appName("PageRankRDD").getOrCreate()
    sc = spark.sparkContext

    # Read data and extract links
    lines = spark.read.text(input_file).rdd.map(lambda r: r[0])

    # Build links with or without URL partitioning
    if use_url_partition:
        links = (lines.map(parseNeighbors)
                 .filter(lambda x: x[0] != '' and x[1] != '')
                 .distinct()
                 .map(lambda x: (x[0], x[1]))
                 .partitionBy(num_partitions, lambda key: url_partition(key, num_partitions))
                 .groupByKey()
                 .cache())
    else:
        links = (lines.map(parseNeighbors)
                 .filter(lambda x: x[0] != '' and x[1] != '')
                 .distinct()
                 .map(lambda x: (x[0], x[1]))
                 .groupByKey(numPartitions=num_partitions)
                 .cache())

    # Initialize ranks
    ranks = links.mapValues(lambda _: 1.0)

    # Start timing
    start_time = time.time()

    # Execute PageRank
    for iteration in range(num_iterations):
        contribs = links.join(ranks).flatMap(
            lambda url_urls_rank: computeContribs(url_urls_rank[1][0], url_urls_rank[1][1])
        )
        ranks = contribs.reduceByKey(add, numPartitions=num_partitions) \
                        .mapValues(lambda rank: rank * 0.85 + 0.15)

    # End timing
    end_time = time.time()
    total_time = end_time - start_time

    # Get the top 10 ranks and save to Google Cloud Storage
    top_ranks = ranks.takeOrdered(10, key=lambda x: -x[1])
    output_text = "Top 10 URLs with highest PageRank:\n"
    output_text += "\n".join([f"{link} has a rank of: {rank}" for link, rank in top_ranks])

    # Save to output path
    output_rdd = sc.parallelize([output_text])
    output_rdd.saveAsTextFile(output_path)

    # Print execution time
    print(f"\nExecution time {'with' if use_url_partition else 'without'} URL partitioning: {total_time:.2f} seconds.")

    # Stop the Spark session
    spark.stop()

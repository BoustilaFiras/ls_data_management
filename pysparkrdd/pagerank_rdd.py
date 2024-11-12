import sys
import re
import time
from pyspark.sql import SparkSession
from operator import add
from typing import Iterable, Tuple
from pyspark import StorageLevel

def parseNeighbors(line: str) -> Tuple[str, str]:
    line = line.strip().rstrip('.')
    parts = re.split(r'\s+', line)
    if len(parts) >= 3:
        source = parts[0].strip('<>')
        destination = parts[2].strip('<>')
        return source, destination
    else:
        return '', ''

def computeContribs(urls: Iterable[str], rank: float) -> Iterable[Tuple[str, float]]:
    num_urls = len(urls)
    for url in urls:
        yield (url, rank / num_urls)

def url_partition(url: str, num_partitions: int) -> int:
    return hash(url) % num_partitions

if __name__ == "__main__":
    if len(sys.argv) != 4:
        print("Usage: pagerank_rdd.py <file> <iterations> <partitioning>", file=sys.stderr)
        sys.exit(-1)

    input_file = sys.argv[1]
    num_iterations = int(sys.argv[2])
    partitioning = sys.argv[3]

    spark = SparkSession.builder.appName("PageRankRDD").getOrCreate()
    sc = spark.sparkContext

    lines = spark.read.text(input_file).rdd.map(lambda r: r[0])
    links = lines.map(parseNeighbors) \
                 .filter(lambda x: x[0] != '' and x[1] != '') \
                 .distinct() \
                 .map(lambda x: (x[0], [x[1]]))

    if partitioning == "by_url":
        num_partitions = 4
        links = links.partitionBy(num_partitions, lambda url: url_partition(url, num_partitions))
        print("Partitionnement par URL activé.")
    elif partitioning == "default":
        print("Aucun partitionnement spécifique activé.")
    else:
        print(f"Mode de partitionnement inconnu : {partitioning}", file=sys.stderr)
        sys.exit(-1)

    links = links.reduceByKey(lambda x, y: x + y).persist(StorageLevel.MEMORY_AND_DISK)
    ranks = links.mapValues(lambda _: 1.0)

    start_time = int(round(time.time() * 1000))

    for iteration in range(num_iterations):
        contribs = links.join(ranks).flatMap(
            lambda url_urls_rank: computeContribs(url_urls_rank[1][0], url_urls_rank[1][1])
        )

        ranks = contribs.reduceByKey(add) \
                        .mapValues(lambda rank: rank * 0.85 + 0.15)

        print(f"Iteration {iteration + 1}")
        for rank in ranks.take(5):
            print(rank)
        print("...")

    end_time = int(round(time.time() * 1000))
    total_time_ms = end_time - start_time

    top_ranks = ranks.takeOrdered(10, key=lambda x: -x[1])
    print("\nTop 10 des entités avec le plus grand PageRank:")
    for (link, rank) in top_ranks:
        print(f"{link} a un rang de: {rank}.")

    top_entity = ranks.max(key=lambda x: x[1])
    print(f"\nEntité avec le plus grand PageRank: {top_entity[0]} avec un rang de {top_entity[1]}.")

    print(f"\nTemps d'exécution total avec partitionnement: {total_time_ms} millisecondes.")

    spark.stop()

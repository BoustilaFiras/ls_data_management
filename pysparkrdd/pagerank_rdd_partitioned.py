# src/pagerank_rdd_partitioned.py

import sys
import re
import time
from pyspark.sql import SparkSession
from operator import add
from typing import Iterable, Tuple

def parseNeighbors(line: str) -> Tuple[str, str]:
    """
    Analyse une ligne au format N-Triples pour extraire un tuple (source, destination).
    """
    line = line.strip().rstrip('.')
    parts = re.split(r'\s+', line)
    if len(parts) >= 3:
        source = parts[0].strip('<>')
        destination = parts[2].strip('<>')
        return source, destination
    else:
        return '', ''

def computeContribs(urls: Iterable[str], rank: float) -> Iterable[Tuple[str, float]]:
    """
    Calcule les contributions d'une URL au rang des autres URLs.
    """
    num_urls = len(urls)
    for url in urls:
        yield (url, rank / num_urls)

def url_partition(url: str, num_partitions: int) -> int:
    """
    Fonction de partitionnement basé sur le hash de l'URL.
    """
    return hash(url) % num_partitions

if __name__ == "__main__":
    if len(sys.argv) != 5:
        print("Usage: pagerank_rdd_partitioned.py <file> <iterations> <num_partitions> <use_url_partition>", file=sys.stderr)
        sys.exit(-1)

    # Arguments
    input_file = sys.argv[1]
    num_iterations = int(sys.argv[2])
    num_partitions = int(sys.argv[3])
    use_url_partition = sys.argv[4].lower() == 'true'  # True or False

    # Initialiser SparkSession
    spark = SparkSession.builder \
        .appName("PageRankRDDPartitioned") \
        .getOrCreate()

    sc = spark.sparkContext

    # Lire les données et extraire les liens
    lines = spark.read.text(input_file).rdd.map(lambda r: r[0])

    # Construire les liens avec ou sans partitionnement par URL
    if use_url_partition:
        links = lines.map(parseNeighbors) \
                     .filter(lambda x: x[0] != '' and x[1] != '') \
                     .distinct() \
                     .map(lambda x: (x[0], x[1])) \
                     .partitionBy(num_partitions, url_partition) \
                     .groupByKey() \
                     .cache()
    else:
        links = lines.map(parseNeighbors) \
                     .filter(lambda x: x[0] != '' and x[1] != '') \
                     .distinct() \
                     .map(lambda x: (x[0], x[1])) \
                     .groupByKey(numPartitions=num_partitions) \
                     .cache()

    # Initialiser les rangs
    ranks = links.mapValues(lambda _: 1.0)

    # Démarrer la mesure du temps
    start_time = time.time()

    # Exécuter PageRank
    for iteration in range(num_iterations):
        contribs = links.join(ranks).flatMap(
            lambda url_urls_rank: computeContribs(url_urls_rank[1][0], url_urls_rank[1][1])
        )

        ranks = contribs.reduceByKey(add, numPartitions=num_partitions) \
                        .mapValues(lambda rank: rank * 0.85 + 0.15)

        # Afficher les rangs intermédiaires pour les premières URLs
        print(f"Iteration {iteration + 1}")
        for rank in ranks.take(5):
            print(rank)
        print("...")

    # Arrêter la mesure du temps
    end_time = time.time()
    total_time = end_time - start_time

    # Afficher les résultats finaux pour les 10 premières URLs
    top_ranks = ranks.takeOrdered(10, key=lambda x: -x[1])
    print("\nTop 10 des entités avec le plus grand PageRank:")
    for (link, rank) in top_ranks:
        print(f"{link} a un rang de: {rank}.")

    top_entity = ranks.max(key=lambda x: x[1])
    print(f"\nEntité avec le plus grand PageRank: {top_entity[0]} avec un rang de {top_entity[1]}.")

    print(f"\nTemps d'exécution total {'avec' if use_url_partition else 'sans'} partitionnement par URL: {total_time:.2f} secondes.")

    spark.stop()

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

    Args:
        line (str): Une ligne du fichier d'entrée.

    Returns:
        Tuple[str, str]: Un tuple contenant l'URI source et l'URI destination.
    """
    # Supprimer le point final et les espaces inutiles
    line = line.strip().rstrip('.')
    parts = re.split(r'\s+', line)
    if len(parts) >= 3:
        # Extraire le sujet et l'objet, en supprimant les chevrons entourant les URIs
        source = parts[0].strip('<>')
        destination = parts[2].strip('<>')
        return source, destination
    else:
        return '', ''  # Retourner des chaînes vides si le format n'est pas correct

def computeContribs(urls: Iterable[str], rank: float) -> Iterable[Tuple[str, float]]:
    """
    Calcule les contributions d'une URL au rang des autres URLs.

    Args:
        urls (Iterable[str]): Les URLs de destination.
        rank (float): Le rang actuel de l'URL source.

    Yields:
        Tuple[str, float]: Un tuple contenant l'URL destination et sa contribution.
    """
    num_urls = len(urls)
    for url in urls:
        yield (url, rank / num_urls)

def url_partition(url: str, num_partitions: int) -> int:
    """
    Fonction de partitionnement personnalisé basée sur le hash de l'URL.

    Args:
        url (str): L'URL à partitionner.
        num_partitions (int): Le nombre total de partitions.

    Returns:
        int: Le numéro de la partition.
    """
    return hash(url) % num_partitions

if __name__ == "__main__":
    if len(sys.argv) != 4:
        print("Usage: pagerank_rdd_partitioned.py <file> <iterations> <num_partitions>", file=sys.stderr)
        sys.exit(-1)

    # Arguments
    input_file = sys.argv[1]
    num_iterations = int(sys.argv[2])
    num_partitions = int(sys.argv[3])

    # Initialiser SparkSession
    spark = SparkSession.builder \
        .appName("PageRankRDDPartitioned") \
        .getOrCreate()

    sc = spark.sparkContext

    # Lire les données et extraire les liens
    lines = spark.read.text(input_file).rdd.map(lambda r: r[0])

    # Construire les liens avec partitionnement personnalisé avant le shuffle
    links = lines.map(parseNeighbors) \
                 .filter(lambda x: x[0] != '' and x[1] != '') \
                 .distinct() \
                 .map(lambda x: (x[0], x[1])) \
                 .partitionBy(num_partitions, url_partition) \
                 .groupByKey() \
                 .cache()

    # Initialiser les rangs (ranks RDD)
    ranks = links.mapValues(lambda _: 1.0)

    # Démarrer la mesure du temps
    start_time = time.time()

    # Exécuter PageRank
    for iteration in range(num_iterations):
        # Calculer les contributions de chaque URL
        contribs = links.join(ranks).flatMap(
            lambda url_urls_rank: computeContribs(url_urls_rank[1][0], url_urls_rank[1][1])
        )

        # Recalculer les rangs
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

    # Identifier l'entité avec le plus grand PageRank
    top_entity = ranks.max(key=lambda x: x[1])
    print(f"\nEntité avec le plus grand PageRank: {top_entity[0]} avec un rang de {top_entity[1]}.")

    # Afficher le temps d'exécution
    print(f"\nTemps d'exécution total avec partitionnement: {total_time:.2f} secondes.")

    # Arrêter Spark
    spark.stop()

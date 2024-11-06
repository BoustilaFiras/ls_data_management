#!/bin/bash

# Paramètres généraux
input_path="gs://public_lddm_data/small_page_links.nt" 
iterations=10
output_base="gs://pagerank_rdd/pagerank_output"
cluster_name="pagerank-cluster"
project_id="fofo01"
region="europe-west1"

# Supprimer les résultats précédents
rm -f execution_times_rdd.txt

# Fonction pour lancer les tests avec une configuration de cluster
run_pagerank_rdd_test() {
    local num_nodes=$1
    local num_partitions=$2
    local use_url_partition=$3

    # Supprimer le cluster s'il existe déjà
    if gcloud dataproc clusters describe $cluster_name --region $region >/dev/null 2>&1; then
        gcloud dataproc clusters delete $cluster_name --region $region --quiet
    fi

    # Créer le cluster avec le nombre de nœuds spécifié
    gcloud dataproc clusters create $cluster_name \
        --region $region \
        --enable-component-gateway \
        --num-workers $num_nodes \
        --worker-machine-type n1-standard-4 \
        --worker-boot-disk-size 500 \
        --master-machine-type n1-standard-4 \
        --master-boot-disk-size 500 \
        --project $project_id \
        --image-version 2.0-debian10

    # Exécuter le script RDD avec et sans partitionnement par URL
    start_time=$(date +%s)
    gcloud dataproc jobs submit pyspark \
        --region $region \
        --cluster $cluster_name \
        gs://pagerank_rdd/pagerank_rdd_partitioned.py -- \
        $input_path $iterations $num_partitions $use_url_partition
    end_time=$(date +%s)

    # Calcul et stockage du temps d'exécution
    echo "${num_nodes} nodes, Partitions: ${num_partitions}, URL Partition: ${use_url_partition}, Execution time: $(($end_time - $start_time)) seconds" >> execution_times_rdd.txt

    # Supprimer le cluster
    gcloud dataproc clusters delete $cluster_name --region $region --quiet
}

# Lancer les tests pour chaque configuration de cluster, partitions et partitionnement URL
for num_nodes in 1 2 4; do
    for num_partitions in 4 8; do
        for use_url_partition in true false; do
            run_pagerank_rdd_test $num_nodes $num_partitions $use_url_partition
        done
    done
done

# Afficher les résultats
cat execution_times_rdd.txt

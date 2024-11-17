#!/bin/bash

# Vérification du nombre d'arguments
if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <num_nodes> <partitioning>"
    echo "num_nodes: 1, 2, or 4"
    echo "partitioning: by_url or default"
    exit 1
fi

# Arguments passés en ligne de commande
num_nodes=$1
partitioning=$2

# Paramètres généraux
input_path="gs://public_lddm_data/page_links_en.nt.bz2"
#input_path="gs://public_lddm_data/small_page_links.nt"
iterations=3
cluster_name="pagerank-dataframe"
project_id="even-boulder-401019"
region="us-central1"

# Vérification des arguments
if [[ "$num_nodes" != "1" && "$num_nodes" != "2" && "$num_nodes" != "4" ]]; then
    echo "Erreur: num_nodes doit être 1, 2 ou 4. Vous avez fourni: $num_nodes."
    exit 1
fi

if [[ "$partitioning" != "by_url" && "$partitioning" != "default" ]]; then
    echo "Erreur: partitioning doit être 'by_url' ou 'default'. Vous avez fourni: $partitioning."
    exit 1
fi

# Suppression du cluster existant (si présent)
if gcloud dataproc clusters describe $cluster_name --region $region >/dev/null 2>&1; then
    echo "Suppression du cluster existant..."
    gcloud dataproc clusters delete $cluster_name --region $region --quiet
fi

# Création du cluster
echo "Création d'un cluster avec $num_nodes nœuds..."
if [ "$num_nodes" -eq 1 ]; then
    gcloud dataproc clusters create $cluster_name \
        --region=$region \
        --single-node \
        --enable-component-gateway \
        --master-machine-type=n2-highmem-4  \
        --master-boot-disk-size=500 \
        --project=$project_id \
        --image-version=2.0-debian10
else
    gcloud dataproc clusters create $cluster_name \
        --region=$region \
        --enable-component-gateway \
        --num-workers=$num_nodes \
        --worker-machine-type=n2-highmem-4  \
        --worker-boot-disk-size=500 \
        --master-machine-type=n2-highmem-4  \
        --master-boot-disk-size=500 \
        --project=$project_id \
        --image-version=2.0-debian10
fi

# Exécution du job PySpark
echo "Exécution du job PySpark..."
start_time=$(date +%s%3N)
gcloud dataproc jobs submit pyspark \
    --region=$region \
    --cluster=$cluster_name \
    gs://pagerank_dataframe01/pagerank_pysparkdf.py -- \
    $input_path $iterations $partitioning
end_time=$(date +%s%3N)

# Temps d'exécution
exec_time=$(($end_time - $start_time))
echo "Temps d'exécution pour $num_nodes nœuds, partitionnement: $partitioning : ${exec_time} ms"

# Suppression du cluster après exécution
echo "Suppression du cluster..."
gcloud dataproc clusters delete $cluster_name --region=$region --quiet

#!/bin/bash

# Vérifier si le nombre correct d'arguments est passé
if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <num_nodes> <partitioning>"
    echo "num_nodes: 1, 2, or 4"
    echo "partitioning: by_url or default"
    exit 1
fi

# Paramètres en ligne de commande
num_nodes=$1
partitioning=$2

# Paramètres généraux
input_path="gs://public_lddm_data/page_links_en.nt.bz2"
iterations=10
output_base="gs://pagerank_dataframe/pagerank_output"
cluster_name="pagerank-cluster"
project_id="fofo01"
region="europe-west1"

# Vérification des valeurs de paramètre
if [[ "$num_nodes" != "1" && "$num_nodes" != "2" && "$num_nodes" != "4" ]]; then
    echo "Erreur: num_nodes doit être 1, 2 ou 4. Vous avez fourni: $num_nodes."
    exit 1
fi

if [[ "$partitioning" != "by_url" && "$partitioning" != "default" ]]; then
    echo "Erreur: partitioning doit être 'by_url' ou 'default'. Vous avez fourni: $partitioning."
    exit 1
fi

# Supprimer le cluster s'il existe déjà
if gcloud dataproc clusters describe $cluster_name --region $region >/dev/null 2>&1; then
    echo "Le cluster existe déjà, suppression en cours..."
    if ! gcloud dataproc clusters delete $cluster_name --region $region --quiet; then
        echo "Erreur lors de la suppression du cluster." >&2
        exit 1
    fi
fi

# Créer le cluster
if [ "$num_nodes" -eq 1 ]; then
    if ! gcloud dataproc clusters create $cluster_name \
        --region=$region \
        --single-node \
        --enable-component-gateway \
        --master-machine-type=n1-standard-4 \
        --master-boot-disk-size=500 \
        --project=$project_id \
        --image-version=2.0-debian10; then
        echo "Erreur lors de la création du cluster." >&2
        exit 1
    fi
else
    if ! gcloud dataproc clusters create $cluster_name \
        --region=$region \
        --enable-component-gateway \
        --num-workers=$num_nodes \
        --worker-machine-type=n1-standard-4 \
        --worker-boot-disk-size=500 \
        --master-machine-type=n1-standard-4 \
        --master-boot-disk-size=500 \
        --project=$project_id \
        --image-version=2.0-debian10; then
        echo "Erreur lors de la création du cluster." >&2
        exit 1
    fi
fi

echo "Running on ${num_nodes} nodes with partitioning: ${partitioning}"

# Chemin de sortie pour les résultats
output_path="${output_base}/${num_nodes}_nodes/${partitioning}"

# Exécuter le job avec mesure en millisecondes
start_time=$(date +%s%3N)
if ! gcloud dataproc jobs submit pyspark \
    --region=$region \
    --cluster=$cluster_name \
    gs://pagerank_dataframe/pagerank_pysparkdf.py -- \
    $input_path $iterations $output_path $partitioning; then
    echo "Erreur lors de l'exécution du job PySpark." >&2
    exit 1
fi
end_time=$(date +%s%3N)

# Calculer et stocker le temps d'exécution en millisecondes
exec_time=$(($end_time - $start_time))
echo "${num_nodes} nodes, Partitioning: ${partitioning}, Execution time: ${exec_time} ms" >> execution_times.txt

# Afficher les résultats dans la console
echo "Execution time for ${num_nodes} nodes, Partitioning: ${partitioning}: ${exec_time} ms"

# Supprimer le cluster pour éviter les frais
if ! gcloud dataproc clusters delete $cluster_name --region=$region --quiet; then
    echo "Erreur lors de la suppression du cluster." >&2
    exit 1
fi

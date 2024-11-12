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
output_base="gs://pagerank_pysparkrdd/pagerank_output"
cluster_name="pagerank-rdd-cluster"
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
echo "Vérification de l'existence du cluster..."
if gcloud dataproc clusters describe $cluster_name --region $region >/dev/null 2>&1; then
    echo "Le cluster $cluster_name existe déjà, suppression en cours..."
    gcloud dataproc clusters delete $cluster_name --region $region --quiet || exit 1
fi

# Créer le cluster
echo "Création du cluster $cluster_name..."
if [ "$num_nodes" -eq 1 ]; then
    gcloud dataproc clusters create $cluster_name \
        --region=$region \
        --single-node \
        --enable-component-gateway \
        --master-machine-type=n1-standard-4 \
        --master-boot-disk-size=500 \
        --project=$project_id \
        --image-version=2.0-debian10 || exit 1
else
    gcloud dataproc clusters create $cluster_name \
        --region=$region \
        --enable-component-gateway \
        --num-workers=$num_nodes \
        --worker-machine-type=n1-standard-4 \
        --worker-boot-disk-size=500 \
        --master-machine-type=n1-standard-4 \
        --master-boot-disk-size=500 \
        --project=$project_id \
        --image-version=2.0-debian10 || exit 1
fi

echo "Cluster $cluster_name créé avec succès."
echo "Running on ${num_nodes} nodes with partitioning: ${partitioning}"

# Chemin de sortie pour les résultats avec timestamp
output_path="${output_base}/${num_nodes}_nodes/${partitioning}"

# Mesure du temps d'exécution en millisecondes
start_time=$(date +%s%3N)

echo "Soumission du job PySpark..."
if ! gcloud dataproc jobs submit pyspark \
    --region=$region \
    --cluster=$cluster_name \
    gs://pagerank_pysparkrdd/pagerank_rdd.py -- \
    $input_path $iterations $partitioning; then
    echo "Erreur lors de l'exécution du job PySpark." >&2
    exit 1
fi

end_time=$(date +%s%3N)

# Calculer et stocker le temps d'exécution en millisecondes
exec_time=$(($end_time - $start_time))
echo "${num_nodes} nodes, Partitioning: ${partitioning}, Execution time: ${exec_time} ms" >> execution_times_rdd01.txt

# Afficher les résultats dans la console
echo "Execution time for ${num_nodes} nodes, Partitioning: ${partitioning}: ${exec_time} ms"

# Supprimer le cluster pour éviter les frais
echo "Suppression du cluster $cluster_name..."
gcloud dataproc clusters delete $cluster_name --region=$region --quiet || exit 1
echo "Cluster $cluster_name supprimé avec succès."

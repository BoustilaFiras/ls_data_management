#!/bin/bash

# Paramètres généraux
input_path="gs://public_lddm_data/small_page_links.nt"
iterations=10
output_base="gs://pagerank_df/pagerank_output"
cluster_name="pagerank-cluster"
project_id="fofo01"
region="europe-west1"

# Lire les arguments ou définir des valeurs par défaut
num_nodes=${1:-1}  # Nombre de nœuds, par défaut 1
partitioning=${2:-"by_url"}  # Type de partitionnement, par défaut "by_url"

# Supprimer les résultats précédents
rm -f execution_times02.txt highest_pagerank02.txt

# Fonction pour lancer les tests avec une configuration de cluster
run_pagerank_test() {
    # Chemin de sortie pour les résultats du test
    local output_path="${output_base}/${num_nodes}_nodes/${partitioning}"

    # Supprimer le cluster s'il existe déjà
    if gcloud dataproc clusters describe $cluster_name --region $region >/dev/null 2>&1; then
        gcloud dataproc clusters delete $cluster_name --region $region --quiet
    fi

    # Configuration du cluster selon le nombre de nœuds spécifié
    if [ "$num_nodes" -eq 1 ]; then
        # Créer un cluster single-node (seulement le nœud maître)
        gcloud dataproc clusters create $cluster_name \
            --region=$region \
            --single-node \
            --master-machine-type=n1-highmem-8 \
            --master-boot-disk-size=500 \
            --project=$project_id \
            --image-version=2.0-debian10
        echo "Running on single-node master only (1 node)"

    else
        # Créer un cluster avec des nœuds de travail pour les configurations avec plusieurs nœuds
        gcloud dataproc clusters create $cluster_name \
            --region=$region \
            --enable-component-gateway \
            --num-workers=$num_nodes \
            --worker-machine-type=n1-standard-4 \
            --worker-boot-disk-size=500 \
            --master-machine-type=n1-standard-4 \
            --master-boot-disk-size=500 \
            --project=$project_id \
            --image-version=2.0-debian10
        echo "Running on $num_nodes nodes with partitioning: $partitioning"
    fi

    # Exécuter le job avec l'option de partitionnement spécifiée
    start_time=$(date +%s)
    gcloud dataproc jobs submit pyspark \
        --region=$region \
        --cluster=$cluster_name \
        gs://pagerank_df/pagerank_pysparkdf.py -- \
        $input_path $iterations $output_path $partitioning | tee -a highest_pagerank02.txt
    end_time=$(date +%s)
    
    # Calcul et stockage du temps d'exécution
    echo "${num_nodes} nodes, Partitioning: ${partitioning}, Execution time: $(($end_time - $start_time)) seconds" >> execution_times02.txt

    # Supprimer le cluster pour éviter les frais
    gcloud dataproc clusters delete $cluster_name --region=$region --quiet
}

# Lancer le test pour les paramètres fournis
run_pagerank_test

# Afficher les résultats
cat execution_times02.txt
cat highest_pagerank02.txt

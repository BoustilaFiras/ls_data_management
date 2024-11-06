#!/bin/bash

# Paramètres généraux
input_path="gs://public_lddm_data/page_links_en.nt.bz2" 
iterations=10
output_base="gs://pagerank_df/pagerank_output"
cluster_name="pagerank-cluster"
project_id="fofo01"
region="europe-west1"

# Supprimer les résultats précédents
rm -f execution_times.txt

# Fonction pour lancer les tests avec une configuration de cluster
run_pagerank_test() {
    local num_nodes=$1
    local partitioning=$2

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

    # Chemin de sortie pour les résultats du test
    output_path="${output_base}/${num_nodes}_nodes/${partitioning}"

    # Exécuter avec l'option de partitionnement spécifiée
    start_time=$(date +%s)
    gcloud dataproc jobs submit pyspark \
        --region $region \
        --cluster $cluster_name \
        gs://pagerank_df/pagerank_pysparkdf.py -- \
        $input_path $iterations $output_path $partitioning
    end_time=$(date +%s)
    
    # Calcul et stockage du temps d'exécution
    echo "${num_nodes} nodes, Partitioning: ${partitioning}, Execution time: $(($end_time - $start_time)) seconds" >> execution_times.txt

    # Supprimer le cluster
    gcloud dataproc clusters delete $cluster_name --region $region --quiet
}

# Lancer les tests pour chaque configuration de cluster et type de partitionnement
for num_nodes in 1 2 4; do
    for partitioning in "by_url" "default"; do
        run_pagerank_test $num_nodes $partitioning
    done
done

# Afficher les résultats
cat execution_times.txt

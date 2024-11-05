#!/bin/bash

# Nom du bucket (vous pouvez conserver le vôtre)
BUCKET_NAME="pagerank_rdd_partitioned-bucket-1"
BUCKET_PATH="gs://${BUCKET_NAME}"

# Chemin du script PySpark local
SCRIPT_LOCAL_PATH="pagerank_rdd_partitioned.py"

# Chemin du script PySpark dans le bucket
SCRIPT_BUCKET_PATH="${BUCKET_PATH}/pagerank_rdd_partitioned.py"

# Chemin des données dans le bucket public
DATA_BUCKET_PATH="gs://public_lddm_data/small_page_links.nt"

# Paramètres du job
NUM_ITERATIONS=3
NUM_PARTITIONS=4

# Nom du cluster (doit être unique)
CLUSTER_NAME="pagerank-cluster"

# Région et zone (assurez-vous qu'elles sont disponibles dans votre projet)
REGION="europe-west1"
ZONE="europe-west1-c"

# Copier le script PySpark dans le bucket
echo "Copie du script PySpark dans le bucket..."
gsutil cp ${SCRIPT_LOCAL_PATH} ${SCRIPT_BUCKET_PATH}

# Créer le cluster Dataproc
echo "Création du cluster Dataproc..."
gcloud dataproc clusters create ${CLUSTER_NAME} \
    --enable-component-gateway \
    --region ${REGION} \
    --zone ${ZONE} \
    --master-machine-type n1-standard-4 \
    --master-boot-disk-size 500 \
    --num-workers 2 \
    --worker-machine-type n1-standard-4 \
    --worker-boot-disk-size 500 \
    --image-version 2.0-debian10 \
    --project $(gcloud config get-value project)

# Soumettre le job PySpark
echo "Soumission du job PySpark..."
gcloud dataproc jobs submit pyspark ${SCRIPT_BUCKET_PATH} \
    --cluster ${CLUSTER_NAME} \
    --region ${REGION} \
    -- ${DATA_BUCKET_PATH} ${NUM_ITERATIONS} ${NUM_PARTITIONS}

# Attendre la fin du job
echo "Attente de la fin du job..."
gcloud dataproc jobs wait $(gcloud dataproc jobs list --cluster ${CLUSTER_NAME} --region ${REGION} --limit 1 --format "value(reference.jobId)") \
    --region ${REGION}

# Supprimer le cluster Dataproc
echo "Suppression du cluster Dataproc..."
gcloud dataproc clusters delete ${CLUSTER_NAME} --region ${REGION} --quiet

echo "Script terminé."

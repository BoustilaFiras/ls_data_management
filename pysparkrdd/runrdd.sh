#!/bin/bash

# General Parameters
input_path="gs://public_lddm_data/small_page_links.nt"
iterations=10
output_base="gs://pagerank_rdd/pagerank_output"
cluster_name="pagerank-cluster"
project_id="fofo01"
region="europe-west1"

# Default values for parameters
num_nodes=${1:-1}  # Number of nodes; default is 1 if not provided
partitioning_type=${2:-"by_url"}  # Partitioning type; default is "by_url" if not provided

# Validate partitioning type
if [[ "$partitioning_type" != "by_url" && "$partitioning_type" != "default" ]]; then
    echo "Invalid partitioning type. Use 'by_url' or 'default'."
    exit 1
fi

# Map partitioning type to boolean for use_url_partition parameter in Python script
use_url_partition=false
if [ "$partitioning_type" == "by_url" ]; then
    use_url_partition=true
fi

# Number of partitions (adjustable as needed)
num_partitions=8

# Remove previous results
rm -f execution_times_rdd.txt highest_pagerank_rdd.txt

# Function to run the PageRank RDD test
run_pagerank_rdd_test() {
    local output_path="${output_base}/${num_nodes}_nodes/${partitioning_type}"

    # Check if the cluster already exists, and delete if it does
    if gcloud dataproc clusters describe $cluster_name --region $region >/dev/null 2>&1; then
        gcloud dataproc clusters delete $cluster_name --region $region --quiet
    fi

    # Cluster creation based on the number of nodes
    if [ "$num_nodes" -eq 1 ]; then
        # Create a single-node cluster (only the master node)
        gcloud dataproc clusters create $cluster_name \
            --region=$region \
            --single-node \
            --master-machine-type=n1-highmem-8 \
            --master-boot-disk-size=500 \
            --project=$project_id \
            --image-version=2.0-debian10
        echo "Running on single-node master only (1 node)"
    else
        # Create a multi-node cluster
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
        echo "Running on $num_nodes nodes with partitioning: $partitioning_type"
    fi

    # Run the Python RDD script with specified partitioning and output path
    start_time=$(date +%s)
    gcloud dataproc jobs submit pyspark \
        --region $region \
        --cluster $cluster_name \
        gs://pagerank_rdd/pagerank_rdd.py -- \
        $input_path $iterations $num_partitions $use_url_partition $output_path
    end_time=$(date +%s)

    # Log the execution time
    echo "${num_nodes} nodes, Partitioning: ${partitioning_type}, Execution time: $(($end_time - $start_time)) seconds" >> execution_times_rdd.txt

    # Delete the cluster to avoid charges
    gcloud dataproc clusters delete $cluster_name --region $region --quiet
}

# Run the PageRank RDD test with provided or default configuration
run_pagerank_rdd_test

# Display results
cat execution_times_rdd.txt

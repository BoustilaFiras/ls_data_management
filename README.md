# Large Scale Data Management- PageRank Implementation Using PySpark RDDs and DataFrames

## Authors

- **Firas Boustila**
- **Anis AIT YACOUB**

## Project Structure

```plaintext
pysparkdf/
├── Largeoutput/        
├── Smalloutput/        
├── pagerank_pysparkdf.py  
├── rundf.sh            
pysparkrdd/
├── Largeoutput/        
├── Smalloutput/        
├── pagerank_rdd.py    
├── runrdd.sh 
graphe/    
```

## Description

This project implements the **PageRank** algorithm using **PySpark**, leveraging both the **RDD** and **DataFrame** APIs. The implementation is tested on two datasets: a "Small" link dataset and a "Large" link dataset. Execution times are compared across different configurations, focusing on partitioning strategies to reduce shuffle costs and improve performance.

---

## Machine Configurations and Parameters

### Machine Configurations:
- **Cluster type**: Google Cloud Dataproc
- **Number of nodes**: 1, 2, and 4
- **Hardware Configuration**:
  - **Master node**: `n2-highmem-4` (16 vCPUs, 16 GB RAM)
  - **Worker nodes** (for multi-node clusters): `n2-highmem-4` (16 vCPUs, 16 GB RAM)
  - **Boot disk size**: 500 GB (SSD)
- **Image Version**: Dataproc `2.0-debian10`

### Parameters:
- **Input path (Large dataset)**: `gs://public_lddm_data/page_links_en.nt.bz2`
- **Input path (Small dataset)**: `gs://public_lddm_data/small_page_links.nt`
- **Iterations**: `3`
- **Partitioning options**:
  - **Default**  
  - **By URL**

---
---

## **Execution**

To execute the code, use the provided shell scripts:

```bash
# For DataFrame-based implementation:
nohup ./rundf.sh <num_nodes> <partitioning_strategy> &

# For RDD-based implementation:
nohup ./runrdd.sh <num_nodes> <partitioning_strategy> &
```

### **Parameters**:
- `<num_nodes>`: Number of nodes (1, 2, or 4)
- `<partitioning_strategy>`:
  - `default`: 
  - `by_url`: 

**Example**:
```bash
nohup ./runrdd.sh 2 by_url &
```

---

## Execution Times

### Small Dataset

| Method        | Nodes | Partitioning       | Execution Time (ms) | Top-Ranked Page                                                                                     | PageRank Value          |
|---------------|-------|--------------------|----------------------|-----------------------------------------------------------------------------------------------------|-------------------------|
| **RDD**       | 1     | Default            | 42,648               | [Attention-deficit hyperactivity disorder](http://dbpedia.org/resource/Attention-deficit_hyperactivity_disorder) | 0.30051150556157313     |
| **RDD**       | 1     | By URL             | 48,342               | [Attention-deficit hyperactivity disorder](http://dbpedia.org/resource/Attention-deficit_hyperactivity_disorder) | 0.30051150556157313     |
| **RDD**       | 2     | Default            | 38,352               | [Attention-deficit hyperactivity disorder](http://dbpedia.org/resource/Attention-deficit_hyperactivity_disorder) | 0.30051150556157313     |
| **RDD**       | 2     | By URL             | 37,606               | [Attention-deficit hyperactivity disorder](http://dbpedia.org/resource/Attention-deficit_hyperactivity_disorder) | 0.30051150556157313     |
| **RDD**       | 4     | Default            | 35,323               | [Attention-deficit hyperactivity disorder](http://dbpedia.org/resource/Attention-deficit_hyperactivity_disorder) | 0.30051150556157313     |
| **RDD**       | 4     | By URL             | 39,927               | [Attention-deficit hyperactivity disorder](http://dbpedia.org/resource/Attention-deficit_hyperactivity_disorder) | 0.30051150556157313     |
| **DataFrame** | 1     | Default            | 63,258               | [United States](http://dbpedia.org/resource/United_States)                                            | 0.21699673319976626     |
| **DataFrame** | 1     | By URL             | 62,051               | [United States](http://dbpedia.org/resource/United_States)                                            | 0.21699673319976626     |
| **DataFrame** | 2     | Default            | 52,193               | [United States](http://dbpedia.org/resource/United_States)                                            | 0.21699673319976626     |
| **DataFrame** | 2     | By URL             | 53,001               | [United States](http://dbpedia.org/resource/United_States)                                            | 0.21699673319976626     |
| **DataFrame** | 4     | Default            | 51,234               | [United States](http://dbpedia.org/resource/United_States)                                            | 0.21699673319976626     |
| **DataFrame** | 4     | By URL             | 51,159               | [United States](http://dbpedia.org/resource/United_States)                                            | 0.21699673319976626     |

---

### Large Dataset

| Method        | Nodes | Partitioning       | Execution Time (ms) | Top-Ranked Page                                                                                     | PageRank Value          |
|---------------|-------|--------------------|----------------------|-----------------------------------------------------------------------------------------------------|-------------------------|
| **RDD**       | 1     | Default            | 4,061,620            | [Living people](http://dbpedia.org/resource/Living_people)                                          | 36,794.33146754494      |
| **RDD**       | 1     | By URL             | 4,458,653            | [Living people](http://dbpedia.org/resource/Living_people)                                          | 36,794.331467545024     |
| **RDD**       | 2     | Default            | 2,175,490            | [Living people](http://dbpedia.org/resource/Living_people)                                          | 36,794.3314675448       |
| **RDD**       | 2     | By URL             | 2,578,884            | [Living people](http://dbpedia.org/resource/Living_people)                                          | 36,794.33146754511      |
| **RDD**       | 4     | Default            | 1,935,046            | [Living people](http://dbpedia.org/resource/Living_people)                                          | 36,794.331467544966     |
| **RDD**       | 4     | By URL             | 1,757,763            | [Living people](http://dbpedia.org/resource/Living_people)                                          | 36,794.331467545155     |
| **DataFrame** | 2     | Default            | 2,002,454            | [Living people](http://dbpedia.org/resource/Living_people)                                          | 0.851333218380058       |
| **DataFrame** | 2     | By URL             | 1,359,522            | [Living people](http://dbpedia.org/resource/Living_people)                                          | 0.8513332183800579      |
| **DataFrame** | 4     | Default            | 1,395,032            | [Living people](http://dbpedia.org/resource/Living_people)                                          | 0.8513332183800575      |
| **DataFrame** | 4     | By URL             | 1,211,390            | [Living people](http://dbpedia.org/resource/Living_people)                                          | 0.8513332183800578      |

---

## Optimizations for Reducing Shuffle Costs

To improve performance and reduce shuffle costs, specific strategies were applied for both the DataFrame and RDD implementations:

### DataFrame Implementation
- **Partitioning by URL**:  
  The `repartitionByRange` function was used to group URLs with similar hash values, minimizing shuffle during join operations.
- **Caching**:  
  The `links` DataFrame was cached to reduce recomputation and leverage in-memory data storage across iterations.

### RDD Implementation
- **Custom Partitioning**:  
  A custom partitioning function assigned URLs to specific partitions based on their hash, reducing shuffle during `join` and `reduceByKey` operations.
- **Efficient Storage**:  
  The RDD `links` was persisted with `MEMORY_AND_DISK` storage to optimize iterative processing.
- **Key Combination**:  
  The use of `reduceByKey` grouped data efficiently, avoiding unnecessary overhead compared to `groupByKey`.

---

### Impact of Optimizations
- **Improved Partitioning**:  
  Strategies like partitioning by URL ensured related data was processed within the same partition, reducing shuffle and enhancing join performance.
- **Reduced Shuffle Costs**:  
  These optimizations led to faster execution times and better scalability, particularly for larger datasets and multi-node setups.

---

### Performance Comparison Graphs

Below are graphs illustrating execution time comparisons for small and large datasets:

#### Large Dataset Execution Times
![Large Dataset Comparison](plot/large_comparison.png)

#### Small Dataset Execution Times
![Small Dataset Comparison](plot/small_comparison.png)


   
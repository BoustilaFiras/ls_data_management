# Projet Large Scale Data Management - Comparaison PySpark DataFrames et RDDs (PageRank)

## Auteurs
- Boustila Firas
- Anis AIT YACOUB

## Objectif
Comparer les performances de l’algorithme PageRank implémenté en PySpark avec DataFrames et RDDs, en testant avec et sans partitionnement d’URL.

## Configuration
Les tests sont réalisés sur des clusters de 1, 2 et 4 nœuds, avec des configurations matérielles identiques pour chaque nœud.

## Données
- **Emplacement des données** : `gs://public_lddm_data/`
- **Petit jeu de données de test** : `small_page_links.nt`

## Exécution
1. Pour la version DataFrames :
   ```bash
   ./rundf.sh
   ```
2. Pour la version RDD :
   ```bash
   ./runrdd.sh
   ```

import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

# Chargement des données
data = pd.read_csv("/home/firas_boustila0/ls_data_management/pyspark/execution_times.txt", sep=", ", engine="python", 
                   names=["num_nodes", "partitioning", "execution_time"])

# Extraction et formatage des colonnes pour les utiliser dans le graphique
data['num_nodes'] = data['num_nodes'].str.extract(r'(\d+)').astype(int)
data['partitioning'] = data['partitioning'].str.split(": ").str[-1]
data['execution_time'] = data['execution_time'].str.extract(r'(\d+)').astype(int)

# Configuration du style et de la palette
sns.set(style="whitegrid", palette="pastel")
plt.figure(figsize=(12, 6))

# Création du line plot avec `seaborn`
sns.lineplot(
    data=data,
    x="num_nodes",
    y="execution_time",
    hue="partitioning",
    marker="o",
    linewidth=2.5,
    palette="viridis"  # Palette de couleurs élégantes
)

# Ajout de titres et de labels
plt.title("Temps d'exécution de PageRank en fonction du nombre de nœuds", fontsize=16, fontweight='bold')
plt.xlabel("Nombre de nœuds", fontsize=14)
plt.ylabel("Temps d'exécution (secondes)", fontsize=14)
plt.legend(title="Type de Partitionnement", title_fontsize='13', fontsize='11')
plt.xticks(fontsize=12)
plt.yticks(fontsize=12)

# Afficher et sauvegarder le graphique
plt.savefig("execution_times_line_plot.png", dpi=300, bbox_inches="tight")
plt.show()

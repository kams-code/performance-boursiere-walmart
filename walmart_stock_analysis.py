"""
Analyse de Performance Boursière - Walmart Stock
Analyse complète des données historiques du cours de l'action Walmart
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, avg, max as spark_max, min as spark_min,
    format_number, year, month
)
import matplotlib.pyplot as plt
import seaborn as sns
import sys


def initialize_spark():
    """Initialise la session Spark"""
    spark = SparkSession.builder \
        .appName("performance_boursiere_walmart") \
        .config("spark.executorEnv.PYSPARK_PYTHON", sys.executable) \
        .getOrCreate()
    print("Session Spark démarrée")
    return spark


def load_data(spark, filepath="walmart_stock.csv"):
    """Charge les données depuis un fichier CSV"""
    df = spark.read.csv(filepath, header=True, inferSchema=True)
    print(f" Données chargées : {df.count()} lignes")
    return df


def explore_data(df):
    """Exploration initiale des données"""
    print("\n" + "="*60)
    print("EXPLORATION DES DONNÉES")
    print("="*60)
    
    print("\nColonnes disponibles :")
    print(df.columns)
    
    print("\nSchéma des données :")
    df.printSchema()
    
    print("\nAperçu des données :")
    df.show(5)
    
    print("\nValeurs manquantes par colonne :")
    df.select([
        spark_sum(col(c).isNull().cast("int")).alias(c)
        for c in df.columns
    ]).show()


def descriptive_analysis(df):
    """Analyse descriptive des données"""
    print("\n" + "="*60)
    print("ANALYSE DESCRIPTIVE")
    print("="*60)
    
    print("\nStatistiques descriptives :")
    df.describe().show()
    
    print("\nMétriques clés :")
    df.agg(
        avg("Close").alias("Prix_moyen_cloture"),
        spark_max("Volume").alias("Volume_max"),
        spark_min("Volume").alias("Volume_min")
    ).show()
    
    # Jour avec le plus haut prix
    max_high = df.agg(spark_max("High")).first()[0]
    print("\nJour avec le prix le plus élevé :")
    df.filter(col("High") == max_high).select("Date", "High").show()
    
    # Analyse de seuil
    threshold = 60
    days_below = df.filter(col("Close") <= threshold).count()
    print(f"\nJours où Close ≤ {threshold}$ : {days_below}")


def advanced_analysis(df):
    """Analyse avancée avec ratios et corrélations"""
    print("\n" + "="*60)
    print("ANALYSE AVANCÉE")
    print("="*60)
    
    # Création du ratio High/Volume
    df_enhanced = df.withColumn("HV_Ratio", col("High") / col("Volume"))
    
    print("\nRatio High/Volume (échantillon) :")
    df_enhanced.select("Date", "High", "Volume", "HV_Ratio").show(5)
    
    # Pourcentage de jours avec High > 80
    high_days = df_enhanced.filter(col("High") > 80).count()
    total_days = df_enhanced.count()
    percentage = round((high_days / total_days) * 100, 2)
    print(f"\nJours avec High > 80$ : {percentage}%")
    
    # Corrélation
    correlation = df_enhanced.stat.corr("High", "Volume")
    print(f"Corrélation High-Volume : {correlation:.4f}")
    
    return df_enhanced


def temporal_analysis(df):
    """Analyse temporelle par année et mois"""
    print("\n" + "="*60)
    print("ANALYSE TEMPORELLE")
    print("="*60)
    
    # Ajout des colonnes temporelles
    df_time = df.withColumn("year", year(col("Date"))) \
                .withColumn("month", month(col("Date")))
    
    print("\nPrix maximum par année :")
    df_time.groupBy("year") \
        .agg(spark_max("High").alias("max_high")) \
        .orderBy("year") \
        .show()
    
    print("\nPrix moyen de clôture par mois :")
    monthly_avg = df_time.groupBy("month") \
        .agg(avg("Close").alias("avg_close")) \
        .orderBy("month")
    monthly_avg.show()
    
    return df_time, monthly_avg


def visualize_data(df, monthly_avg):
    """Génération des visualisations"""
    print("\n" + "="*60)
    print("VISUALISATIONS")
    print("="*60)
    
    # Style
    sns.set_style("whitegrid")
    
    # 1. Distribution des prix de clôture
    df_close_pd = df.select("Close").toPandas()
    
    plt.figure(figsize=(10, 6))
    sns.histplot(df_close_pd["Close"], bins=30, kde=True, color='steelblue')
    plt.title("Distribution des Prix de Clôture", fontsize=14, fontweight='bold')
    plt.xlabel("Prix de clôture ($)")
    plt.ylabel("Fréquence")
    plt.tight_layout()
    plt.savefig("distribution_close.png", dpi=300)
    print("Graphique sauvegardé : distribution_close.png")
    plt.show()
    
    # 2. Moyenne mensuelle
    df_month_pd = monthly_avg.toPandas()
    
    plt.figure(figsize=(10, 6))
    sns.barplot(x="month", y="avg_close", data=df_month_pd, palette="viridis")
    plt.title("Prix Moyen de Clôture par Mois", fontsize=14, fontweight='bold')
    plt.xlabel("Mois")
    plt.ylabel("Prix moyen ($)")
    plt.tight_layout()
    plt.savefig("monthly_average.png", dpi=300)
    print("Graphique sauvegardé : monthly_average.png")
    plt.show()
    
    # 3. Relation High-Volume
    df_sample = df.select("High", "Volume").sample(fraction=0.1).toPandas()
    
    plt.figure(figsize=(10, 6))
    sns.scatterplot(x="High", y="Volume", data=df_sample, alpha=0.5, color='coral')
    plt.title("Relation entre Prix Maximum et Volume", fontsize=14, fontweight='bold')
    plt.xlabel("Prix High ($)")
    plt.ylabel("Volume")
    plt.tight_layout()
    plt.savefig("high_volume_correlation.png", dpi=300)
    print("Graphique sauvegardé : high_volume_correlation.png")
    plt.show()


def main():
    """Fonction principale orchestrant l'analyse"""
    print("\n" + "="*60)
    print("ANALYSE BOURSIÈRE WALMART - DÉBUT")
    print("="*60)
    
    # Initialisation
    spark = initialize_spark()
    
    try:
        # Chargement et exploration
        df = load_data(spark)
        explore_data(df)
        
        # Analyses
        descriptive_analysis(df)
        df_enhanced = advanced_analysis(df)
        df_time, monthly_avg = temporal_analysis(df_enhanced)
        
        # Visualisations
        visualize_data(df_time, monthly_avg)
        
        print("\n" + "="*60)
        print("ANALYSE TERMINÉE AVEC SUCCÈS")
        print("="*60)
        
    except Exception as e:
        print(f"\n✗ Erreur lors de l'analyse : {e}")
        raise
    
    finally:
        spark.stop()
        print(" Session Spark fermée")


if __name__ == "__main__":
    main()
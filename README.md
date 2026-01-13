# 📊 Analyse de Performance Boursière - Walmart Stock

Analyse complète des données historiques du cours de l'action Walmart utilisant Apache Spark et Python.

## 📋 Description

Ce projet réalise une analyse approfondie des données boursières de Walmart, incluant des statistiques descriptives, des analyses temporelles, des corrélations et des visualisations graphiques. L'analyse est effectuée avec PySpark pour le traitement distribué des données et des bibliothèques de visualisation Python.

## ✨ Fonctionnalités

### 🔍 Exploration des Données
- Chargement et validation des données CSV
- Détection des valeurs manquantes
- Aperçu de la structure des données

### 📈 Analyse Descriptive
- Statistiques descriptives (moyenne, min, max, écart-type)
- Identification des valeurs extrêmes
- Analyse de seuils de prix

### 🧮 Analyse Avancée
- Calcul du ratio High/Volume (HV_Ratio)
- Corrélation entre prix maximum et volume
- Pourcentages et métriques personnalisées

### 📅 Analyse Temporelle
- Évolution des prix par année
- Moyennes mensuelles de clôture
- Tendances saisonnières

### 📊 Visualisations
- Distribution des prix de clôture
- Graphique des moyennes mensuelles
- Diagramme de dispersion High vs Volume

## 🛠️ Technologies Utilisées

- **Python 3.x**
- **Apache Spark** (PySpark) - Traitement de données distribuées
- **Pandas** - Manipulation de données
- **Matplotlib** - Visualisations
- **Seaborn** - Visualisations statistiques

## 📦 Installation

### Prérequis

```bash
# Python 3.7 ou supérieur
python --version
```

### Installation des dépendances

```bash
pip install pyspark pandas matplotlib seaborn
```

Ou avec un fichier requirements.txt :

```bash
pip install -r requirements.txt
```

**Contenu de requirements.txt :**
```
pyspark>=3.0.0
pandas>=1.3.0
matplotlib>=3.4.0
seaborn>=0.11.0
```

## 🚀 Utilisation

### Exécution du script

```bash
python walmart_stock_analysis.py
```

### Structure du projet

```
walmart-stock-analysis/
│
├── walmart_stock_analysis.py    # Script principal
├── walmart_stock.csv            # Données source
├── README.md                    # Ce fichier
├── requirements.txt             # Dépendances Python
├── distribution_close.png
├── monthly_average.png
└── high_volume_correlation.png
```

## 📊 Données

### Format du fichier CSV

Le fichier `walmart_stock.csv` doit contenir les colonnes suivantes :

| Colonne    | Type  | Description                        |
|------------|-------|------------------------------------|
| Date       | Date  | Date de la transaction             |
| Open       | Float | Prix d'ouverture                   |
| High       | Float | Prix maximum de la journée         |
| Low        | Float | Prix minimum de la journée         |
| Close      | Float | Prix de clôture                    |
| Volume     | Int   | Volume de transactions             |
| Adj Close  | Float | Prix de clôture ajusté             |

### Exemple de données

```csv
Date,Open,High,Low,Close,Volume,Adj Close
2012-01-03,59.970001,61.060001,59.869999,60.330002,12668800,52.619235
2012-01-04,60.209999,60.349998,59.470001,59.709999,9593300,52.078475
```

## 📈 Résultats

L'analyse génère :

1. **Statistiques descriptives** affichées dans la console
2. **Trois graphiques PNG** :
   - Distribution des prix de clôture
   - Moyennes mensuelles
   - Corrélation High-Volume

## 🔧 Personnalisation

### Modifier le seuil d'analyse

Dans la fonction `descriptive_analysis()` :

```python
threshold = 60  # Modifier cette valeur
```

### Ajuster l'échantillonnage pour la visualisation

Dans la fonction `visualize_data()` :

```python
df.sample(fraction=0.1)  # 10% des données
```

## 📝 Exemple de sortie

```
=============================================================
ANALYSE BOURSIÈRE WALMART - DÉBUT
=============================================================
✓ Session Spark démarrée
✓ Données chargées : 1258 lignes

=============================================================
EXPLORATION DES DONNÉES
=============================================================
[...]

=============================================================
✓ ANALYSE TERMINÉE AVEC SUCCÈS
=============================================================
✓ Session Spark fermée
```

## 🤝 Contribution

Les contributions sont les bienvenues ! N'hésitez pas à :

1. Forker le projet
2. Créer une branche pour votre fonctionnalité (`git checkout -b feature/AmazingFeature`)
3. Commiter vos changements (`git commit -m 'Add AmazingFeature'`)
4. Pousser vers la branche (`git push origin feature/AmazingFeature`)
5. Ouvrir une Pull Request

## 📄 Licence

Ce projet est sous licence MIT. Voir le fichier `LICENSE` pour plus de détails.

## 👤 Auteur

 Daina KAMTA - kamtadaina24@gmail.com

## 🙏 Remerciements

- Données boursières Walmart
- Documentation Apache Spark
- Communauté Python

## 📞 Support

Pour toute question ou problème :
- Ouvrir une issue sur GitHub
- Contacter : kamtadaina24@gmail.com

---

**Note :** Assurez-vous d'avoir Java installé (requis pour PySpark) avant d'exécuter le script.
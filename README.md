# Projet final Apache Spark — Méga données II

Université Euromed de Fès — EIDIA — Cycle ingénieur Big Data Analytics, 2026-2027
Encadrant : Pr. Mountasser Imadeddine

Trois projets réalisés avec **Apache Spark 3.5.6** et **Scala 2.12.18** (Java 17, Maven) :

| Projet | Sujet | Outils |
|---|---|---|
| I. Tournois de tennis | Graphe des matchs (vainqueur → perdant) : finale ATP 2015 et matchs ATP 2020-2022 | GraphX, GraphFrames |
| II. Prix Airbnb | Estimation du prix d'une location à San Francisco | Spark SQL, MLlib |
| III. Détection d'intrusions | Classification de flux CICIDS2017 en temps réel, alertes et supervision | MLlib, Kafka, Structured Streaming, HDFS |

**Rapport complet : [`rapport/Rapport_final.pdf`](rapport/Rapport_final.pdf)** (sources LaTeX dans `rapport/latex/`).

## Membres et répartition

| Membre | Nom | GitHub | Parties |
|---|---|---|---|
| A | Imane MALIKI | [faaaith2005](https://github.com/faaaith2005) | Tennis I.1 Q1-Q8 · Airbnb Q1-Q2 · Job 1, Job 2 |
| B | Jade-Dine Atanda ALABI | [Chen729689OUGK](https://github.com/Chen729689OUGK) | Tennis I.1 Q9-Q13 · Airbnb Q3-Q4 · Kafka/HDFS, Job 3 |
| C | Hanae TALEBI | [hanaetlb](https://github.com/hanaetlb) | Tennis I.2 Q1-Q3 · Airbnb Q5-Q6 · Job 4 |
| D | Ayman BOUATTANE | [Ayman-Bouattane](https://github.com/Ayman-Bouattane) | Tennis I.2 Q4-Q8 · Airbnb Q7-Q9 · Job 5, Job 6 |

Chaque fichier source porte la lettre de son auteur ; chaque membre réutilise les fonctions du précédent.

| Fichier | Membre | Contenu |
|---|---|---|
| `TennisA.scala` | A | Graphe GraphX de la finale ATP 2015, Q1-Q8 |
| `TennisB.scala` | B | Confrontations, degrés, PageRank sur le graphe inversé (Q9-Q13) |
| `TennisC.scala` | C | DataFrames, graphe GraphFrames 2020-2022, résultats d'un tournoi (Q1-Q3) |
| `TennisD.scala` | D | Sous-graphes, composantes connexes, top 10 par victoires et PageRank (Q4-Q8) |
| `AirbnbA.scala` | A | Exploration et préparation (Q1-Q2) |
| `AirbnbB.scala` | B | `preparerDonnees`, `construirePipeline` : forêt aléatoire de régression (Q3-Q4) |
| `AirbnbC.scala` | C | `decouper` : 80/20 et validation (Q5-Q6) |
| `AirbnbD.scala` | D | Grille de paramètres, validation croisée RMSE, prédictions (Q7-Q9) |
| `Job1Preparation.scala` | A | Exploration, nettoyage, encodage, découpage de CICIDS2017 |
| `Job2Training.scala` | A | Régression logistique, arbre, forêt aléatoire ; sélection et sauvegarde du modèle |
| `Job3Producer.scala` | B | Producteur Kafka (`network-events`) à débit configurable |
| `Job4Streaming.scala` | C | Détection en streaming (`foreachBatch`), gestion des événements invalides |
| `Job5Alertes.scala` | D | Alertes vers Kafka (`intrusion-alerts`) et HDFS (Parquet par date), checkpoints durables |
| `Job6Supervision.scala` | D | 7 agrégations temporelles (fenêtres, watermark) et tableau de bord |
| `Test.scala` | — | Test d'écriture de l'environnement Spark |

## Organisation du dépôt

```
pom.xml                 dépendances (Spark 3.5.6, GraphFrames 0.9.3, Kafka)
src/main/scala/         code source (voir le tableau ci-dessus)
modele_final/           modèle de détection entraîné (PipelineModel) et features.txt
scripts/                setup_kafka_hdfs.sh (B), lancer_job5_job6.sh (D)
sortie.txt              lien de téléchargement du jeu de test préparé (sortie/test)
rapport/Rapport_final.pdf   rapport du groupe
rapport/latex/          sources du rapport
rapport/membres/A..D/   rapports individuels d'origine
```

## Données (non versionnées)

- `datasource/` : `airbnb-data.csv`, `match_scores_2020-2022.csv`, `player_overviews.csv`, `tournaments_2020-2022.csv` (fournis avec le sujet)
- `datasource/cicids/` : fichiers CSV de [CICIDS2017](https://www.unb.ca/cic/datasets/ids-2017.html)
- `sortie/test` : jeu de test produit par le Job 1, téléchargeable par le lien de `sortie.txt`

## Lancement

```bash
mvn -q compile exec:exec -Dmain.class=TennisD      # tout objet : TennisA..D, AirbnbA..D, Job1Preparation, Job2Training, Job4Streaming
```

Chaîne streaming (Kafka sur `localhost:9092`, HDFS sur `hdfs://localhost:9000`, topics créés par `scripts/setup_kafka_hdfs.sh`) :

```bash
./scripts/lancer_job5_job6.sh job5                 # alertes -> Kafka + HDFS
./scripts/lancer_job5_job6.sh job6                 # tableau de bord
./scripts/lancer_job5_job6.sh producteur 100 600   # 600 événements, un toutes les 100 ms
```

La durée du micro-batch se règle avec la variable `TRIGGER` (par exemple `TRIGGER="10 seconds"`).

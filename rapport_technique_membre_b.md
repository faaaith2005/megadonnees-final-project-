# Contribution du Membre B — Rapport Technique

**Projet Final Apache Spark :** Tennis (I.1), Airbnb (II) et IDS Temps Réel (III)  
**Auteur :** Membre B — Équipe Projet Mégadonnées

---

## 1. Analyse des Tournois de Tennis — Final ATP Tour (Partie I.1, Questions 9 à 13)

Dans le prolongement de la modélisation GraphX mise en place par le Membre A (où chaque sommet représente un joueur et chaque arête orientée relie le vainqueur vers le perdant), la classe `TennisB.scala` implémente l'analyse des confrontations répétées, des bilans victoires/défaites et du classement d'importance par **PageRank**.

### 1.1 Confrontations multiples (Question 9)

Afin d'identifier si deux joueurs se sont affrontés plus d'une fois (notamment en phase de groupe puis en phase finale), chaque paire `(vainqueur, perdant)` est normalisée par ordre alphabétique des noms avant d'agréger le compteur `head2HeadCount` via `reduceByKey(_ + _)`.

* **Résultat obtenu :** Seuls **Novak Djokovic** et **Roger Federer** se sont affrontés à deux reprises (`Novak Djokovic et Roger Federer ont joué 2 fois.`), d'abord en phase de groupe (`G1`, victoire de Federer) puis en finale (`F`, victoire de Djokovic).

### 1.2 Bilan des victoires et défaites par degrés du graphe (Questions 10 à 12)

La direction des arêtes (*Vainqueur → Perdant*) permet d'utiliser directement les degrés GraphX :
* **`outDegrees`** mesure le nombre de victoires.
* **`inDegrees`** mesure le nombre de défaites.

L'utilisation de jointures (`join` et `leftOuterJoin`) avec la liste complète des sommets permet d'extraire :
* **Joueurs ayant au moins une victoire :** Novak Djokovic, Roger Federer, Kei Nishikori, Andy Murray, Stan Wawrinka, Rafael Nadal.
* **Joueurs ayant au moins une défaite :** l'ensemble des 8 joueurs du tournoi.
* **Joueurs ayant gagné ET perdu au moins un match :** Djokovic, Federer, Nishikori, Murray, Wawrinka et Nadal.
* **Joueurs sans aucune victoire (`outDegrees` absent) :** **Tomas Berdych** et **David Ferrer**.
* **Joueurs sans aucune défaite (`inDegrees` absent) :** **Aucun joueur**, car même le vainqueur final (Novak Djokovic) s'est incliné une fois en phase de groupe face à Roger Federer.

### 1.3 Classement d'importance via PageRank (Question 13)

Pour que le transfert d'importance s'effectue du perdant vers le vainqueur (conformément à l'astuce du sujet), le graphe est inversé avec la méthode **`graph.reverse`** avant d'exécuter `pageRank(0.0001)`.

| Rang | Joueur (Pays) | ID Sommet | Score PageRank | Victoires brutes |
| :---: | :--- | :---: | :---: | :---: |
| 1 | **Novak Djokovic (SRB)** | 1 | **3.3831** | 4 |
| 2 | Roger Federer (SUI) | 3 | 3.2665 | 4 |
| 3 | Rafael Nadal (ESP) | 17 | 0.3909 | 3 |

* **Observation et comparaison avec le nombre brut de victoires :**  
  En comptant uniquement le nombre de matchs gagnés, **Novak Djokovic** (4 victoires) et **Roger Federer** (4 victoires) sont à égalité devant **Rafael Nadal** (3 victoires), suivis de Stan Wawrinka (2), Andy Murray (1), Kei Nishikori (1), Tomas Berdych (0) et David Ferrer (0). En revanche, **PageRank** départage nettement les deux premiers en plaçant **Novak Djokovic en 1ère position (3.3831)** devant **Roger Federer (3.2665)** et **Rafael Nadal (0.3909)**. En effet, PageRank pondère non seulement le volume de victoires, mais aussi le prestige (score) des adversaires battus : battre Federer en finale et Nadal en demi-finale transfère davantage d'importance que de battre des joueurs éliminés dès les phases de poules.

![Exécution de TennisB - Questions 9 à 12](docs/images/tennis_q9_q12.png)
*Figure 1a : Confrontations multiples et degrés entrants/sortants (`TennisB.scala`, Q9 à Q12).*

![Top 3 PageRank et comparaison avec le nombre de victoires](docs/images/tennis_q13_pagerank.png)  
*Figure 1b : Classement PageRank sur le graphe inversé et comparaison avec les victoires brutes (`TennisB.scala`, Q13).*

---

## 2. Estimation du Prix de Location Airbnb (Questions 3 et 4)

À partir du DataFrame nettoyé issu de l'étape préparatoire (`AirbnbA.scala` : concaténation `host_id`/`id`, typage numérique, filtrage des prix négatifs ou nuls et des durées > 365 nuits, suppression des lignes sans quartier ou type de logement), la classe `AirbnbB.scala` définit l'algorithme de Machine Learning et le **Pipeline MLlib** réutilisables par les Membres C et D.

### 2.1 Choix de l'algorithme de régression (Question 3)

L'objectif étant de prédire une variable cible continue (`price`), il s'agit d'un problème de **régression supervisée**. L'algorithme retenu est **`RandomForestRegressor`** (Forêt Aléatoire) :
* Les interactions entre les caractéristiques d'un logement (localisation géographique `latitude`/`longitude`, quartier `neighbourhood`, type de logement `room_type`, disponibilité et avis) et son prix sont fortement non linéaires.
* `RandomForestRegressor` gère nativement ces non-linéarités ainsi que les variables catégorielles encodées en One-Hot sans imposer de normalisation stricte.
* L'agrégation de plusieurs arbres de décision réduit la variance et limite le risque de surapprentissage par rapport à un arbre unique, tout en s'intégrant directement avec `ParamGridBuilder` et `CrossValidator` pour l'optimisation finale (RMSE).

### 2.2 Architecture du Pipeline MLlib (Question 4)

Le pipeline a été encapsulé dans la méthode publique `AirbnbB.construirePipeline()` afin d'enchaîner proprement tous les estimateurs et transformateurs dans l'ordre exigé :

1. **`StringIndexer`** : convertit les variables catégorielles (`neighbourhood`, `room_type`) en index numériques (`_index`), avec `setHandleInvalid("keep")`.
2. **`Imputer` (stratégie `mean`)** : remplace les valeurs manquantes des variables numériques (notamment `reviews_per_month`) par la moyenne de la colonne.
3. **`OneHotEncoder`** : transforme les colonnes indexées en vecteurs binaires creux (`_vec`).
4. **`VectorAssembler`** : regroupe toutes les colonnes numériques imputées et les vecteurs catégoriels encodés dans une colonne unique **`features`** (dimension 46).
5. **`RandomForestRegressor`** : modèle final configuré avec `labelCol = "price"`, `featuresCol = "features"` et `seed = 42`.

De plus, une méthode `AirbnbB.preparerDonnees(spark)` a été factorisée pour que les Membres C (découpage 80/20 et validation) et D (grille d'hyperparamètres et prédictions) consomment exactement le même schéma de données (**4 789 annonces propres** prêtes pour le pipeline).

| ID | Quartier (`neighbourhood`) | Type (`room_type`) | Prix réel | Prédiction |
| :--- | :--- | :--- | :---: | :---: |
| `1169_958` | Western Addition | Entire home/apt | 170.0 | 266.45 |
| `8904_5858` | Bernal Heights | Entire home/apt | 235.0 | 244.97 |
| `21994_7918` | Haight Ashbury | Private room | 65.0 | 121.33 |
| `22402_8014` | Outer Mission | Private room | 60.0 | 107.90 |
| `21994_8142` | Haight Ashbury | Private room | 65.0 | 122.33 |

*Aperçu des 5 premières lignes transformées par le pipeline `AirbnbB.scala` (avant optimisation des hyperparamètres).*

![Exécution du pipeline MLlib dans AirbnbB.scala](docs/images/airbnb_pipeline.png)  
*Figure 2 : Vérification du pipeline MLlib (4 789 annonces, 5 étapes) et aperçu des transformations dans `AirbnbB.scala`.*

---

## 3. Système Intelligent de Détection d'Intrusions — Infrastructure et Job 3

Dans le cadre du Projet III (IDS temps réel), le Membre B a assuré la mise en place de l'environnement distribué (**Kafka** et **HDFS**) ainsi que le développement du producteur Kafka (`Job3Producer.scala`) chargé de simuler le flux continu d'événements réseau.

### 3.1 Configuration de l'environnement Kafka (KRaft) et HDFS

L'environnement a été déployé et scripté (`scripts/setup_kafka_hdfs.sh`) pour assurer une reproduction fiable :
* **HDFS :** démarrage des démons (`NameNode`, `DataNode`, `SecondaryNameNode`) et création de l'arborescence dédiée `/user/ids/alerts` (stockage des alertes Parquet) et `/user/ids/checkpoints` (tolérance aux pannes du streaming).
* **Kafka (mode KRaft sans Zookeeper) :** formatage du répertoire de logs via `kafka-storage.sh` et démarrage du broker sur `localhost:9092`.
* **Création et partitionnement des topics :** les deux topics imposés par le cahier des charges — **`network-events`** (ingestion) et **`intrusion-alerts`** (alertes) — ont été créés avec **3 partitions** chacun et un facteur de réplication de `1` (environnement local mono-broker). Ce choix de **3 partitions** permet de paralléliser la lecture et l'écriture côté Spark Structured Streaming sur plusieurs tâches simultanées tout en conservant l'ordre des événements par clé (`event_id`).

### 3.2 Développement du Producteur Kafka (`Job3Producer.scala`)

La classe `Job3Producer` lit le jeu de test préparé par `Job1Preparation` (`sortie/test` au format Parquet) et simule un flux réseau réaliste vers le topic `network-events` :
* **Contrainte anti-fuite de données :** la colonne cible **`label`** est explicitement supprimée (`.drop("label")`) avant la sérialisation JSON.
* **Identifiant stable et horodatage :** chaque message JSON conserve `event_id` (utilisé également comme clé de partitionnement Kafka), les métadonnées (`flow_id`, `source_ip`, `source_port`, `destination_ip`, `protocol`, `timestamp`), toutes les features numériques et un champ **`published_at`** ajouté au moment de l'envoi.
* **Débit configurable :** 500 événements publiés progressivement à un intervalle configurable (`200 ms`, taille ≈ `1 906–2 313 octets/message`).

![Exécution du producteur Kafka Job3Producer.scala](docs/images/job3_producer.png)  
*Figure 3 : Exécution du producteur Kafka `Job3Producer.scala` (500 événements publiés sur `network-events`).*

![Messages JSON consommés depuis le topic network-events](docs/images/kafka_consumer.png)  
*Figure 4 : Messages JSON publiés dans le topic Kafka `network-events` (sans la colonne `label`).*

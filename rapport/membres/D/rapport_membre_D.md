# Membre D — Tennis I.2 (Q4 à Q8), Airbnb (Q7 à Q9), Jobs 5 et 6

> Code : `src/main/scala/TennisD.scala` et `src/main/scala/AirbnbD.scala`.
> Exécution : `mvn -q exec:exec -Dmain.class=TennisD` (resp. `AirbnbD`), données dans `datasource/`.
> Chaque exécution affiche ses résultats dans la console (le dossier `sortie/` n'est pas versionné).

---

## I.2 ATP World Tour (2020-2022) — Questions 4 à 8

Nous réutilisons le graphe construit par le membre C (`TennisC.construireGraphe`) : les sommets sont
les joueurs (`id`, `name`, `country`, `birthdate`) et chaque arête est un match orienté du vainqueur
(`src`) vers le perdant (`dst`), avec le tournoi, l'année, le tour (`round`) et le score.

### Q4 — Sous-graphe « nitto-atp-finals » 2020

Le sous-graphe est obtenu par un filtre sur les arêtes, suivi de la suppression des sommets isolés,
comme dans l'atelier GraphFrames :

```scala
graphe.filterEdges("tourn_name = 'nitto-atp-finals' and year = 2020").dropIsolatedVertices()
```

Résultat : **8 joueurs et 15 matchs** (12 matchs de poule, 2 demi-finales, 1 finale).
Les 8 joueurs sont Medvedev, Thiem, Nadal, Djokovic, Tsitsipas, Zverev, Rublev et Schwartzman.

### Q5 — Détection des deux groupes

Lors de la phase de poules (« Round Robin »), un joueur ne rencontre que les joueurs de son groupe.
Si l'on ne garde que les arêtes « Round Robin », le graphe se sépare donc en deux parties qui ne
sont reliées par aucun match. Les **composantes connexes** (`connectedComponents`) donnent ainsi
directement les deux groupes, sans connaître le tirage au sort.

| Groupe | Joueurs |
|---|---|
| 1 | Novak Djokovic, Daniil Medvedev, Alexander Zverev, Diego Schwartzman |
| 2 | Rafael Nadal, Dominic Thiem, Stefanos Tsitsipas, Andrey Rublev |

Chaque composante contient bien 4 joueurs (6 matchs par groupe = toutes les paires possibles de 4 joueurs).
Dans la sortie, chaque groupe est identifié par le numéro de sa composante (`component` : 111669149696
pour le groupe 1, 463856467968 pour le groupe 2), comme dans l'atelier GraphFrames.

### Q6 — Les deux qualifiés de chaque groupe

Le nombre de victoires d'un joueur en poule est son **degré sortant** (`outDegrees`) dans le
sous-graphe « Round Robin ». On classe ensuite les joueurs de chaque groupe avec une fenêtre
(`row_number` partitionné par groupe) et on garde les deux premiers.

| Groupe | Qualifié | Victoires |
|---|---|---|
| 1 | Daniil Medvedev | 3 |
| 1 | Novak Djokovic | 2 |
| 2 | Dominic Thiem | 2 |
| 2 | Rafael Nadal | 2 |

Le résultat est cohérent avec les demi-finales du graphe : Thiem bat Djokovic et Medvedev bat Nadal,
puis Medvedev remporte la finale contre Thiem.

### Q7 — Sous-graphe des tournois les plus importants

Le fichier des matchs ne contient pas la catégorie du tournoi. Nous la récupérons dans
`tournaments_2020-2022.csv` par une jointure sur la clé (`tourn_id`, `year`) (l'identifiant seul ne
suffit pas, car un même tournoi revient chaque année). Nous gardons les arêtes dont `tourn_type` vaut
« Grand Slam », « Masters 1000 » ou « ATP 500 », puis nous reconstruisons le GraphFrame avec les mêmes
sommets et supprimons les sommets isolés.

Résultat : **519 joueurs et 5 588 matchs**. Toutes les clés des matchs trouvent un tournoi
correspondant (164 tournois-année, aucun manquant).

| Année | Grand Slam | Masters 1000 | ATP 500 |
|---|---|---|---|
| 2020 | 605 matchs (3 tournois) | 274 (3) | 298 (7) |
| 2021 | 956 (4) | 707 (8) | 475 (9) |
| 2022 | 956 (4) | 718 (8) | 599 (13) |

On remarque l'effet de la saison 2020 (COVID-19) : Wimbledon annulé (3 Grands Chelems au lieu de 4)
et seulement 3 Masters 1000 joués.

### Q8 — Top 10 des joueurs en 2020 (deux alternatives)

**Remarque préalable.** Le fichier des matchs contient aussi les tours de qualification
(« 1st/2nd/3rd Round Qualifying », environ 3 200 matchs). Lors d'un premier essai, un joueur issu des
qualifications (Pedro Martinez) apparaissait dans le top 10 grâce à ses victoires en qualifications.
Pour mesurer la performance dans les tournois eux-mêmes, nous ne gardons que le **tableau principal**
(`round not like '%Qualifying%'`) de l'année 2020.

**Alternative 1 : nombre de victoires (degré sortant).**

| # | Joueur | Victoires |
|---|---|---|
| 1 | Novak Djokovic (SRB) | 33 |
| 2 | Andrey Rublev (RUS) | 32 |
| 3 | Stefanos Tsitsipas (GRE) | 22 |
| 4 | Dominic Thiem (AUT) | 21 |
| 5 | Rafael Nadal (ESP) | 21 |
| 6 | Alexander Zverev (GER) | 19 |
| 7 | Pablo Carreno Busta (ESP) | 19 |
| 8 | Daniil Medvedev (RUS) | 18 |
| 9 | Milos Raonic (CAN) | 18 |
| 10 | Borna Coric (CRO) | 15 |

**Alternative 2 : PageRank sur le graphe inversé.** Comme indiqué dans l'astuce de la partie I.1,
on inverse les arêtes (perdant → vainqueur) pour que l'importance « remonte » vers les vainqueurs,
puis on applique `pageRank` (probabilité de réinitialisation 0,15, 10 itérations). Une victoire
contre un joueur lui-même important rapporte alors plus qu'une victoire contre un joueur faible.

| # | Joueur | PageRank |
|---|---|---|
| 1 | Novak Djokovic (SRB) | 10,48 |
| 2 | Rafael Nadal (ESP) | 8,15 |
| 3 | Dominic Thiem (AUT) | 7,77 |
| 4 | Andrey Rublev (RUS) | 7,36 |
| 5 | Pablo Carreno Busta (ESP) | 6,47 |
| 6 | Alexander Zverev (GER) | 6,44 |
| 7 | Diego Schwartzman (ARG) | 5,84 |
| 8 | Daniil Medvedev (RUS) | 4,94 |
| 9 | Stefanos Tsitsipas (GRE) | 4,76 |
| 10 | Lorenzo Sonego (ITA) | 4,25 |

**Comparaison.** Les deux méthodes s'accordent sur le n° 1 (Djokovic) et sur 8 des 10 joueurs.
Le PageRank fait monter Nadal (2e au lieu de 5e) et Thiem, dont les victoires sont venues contre des
adversaires très bien classés (Nadal a gagné Roland-Garros, Thiem l'US Open). À l'inverse, Rublev
recule : 19 de ses 32 victoires viennent des ATP 500, contre des adversaires en moyenne moins forts ;
Tsitsipas perd aussi des places. Raonic et Coric sortent du top 10 au profit
de Schwartzman et Sonego. Le classement PageRank est plus proche du classement ATP officiel de fin
2020 (Djokovic, Nadal, Thiem en tête), car il tient compte de la qualité des adversaires et pas
seulement du nombre de matchs gagnés.

---

## II. Airbnb — Questions 7 à 9

> Version finale : le modèle retenu est entraîné sans les 31 annonces de plus de 1 000 $ (RMSE test 162,0,
> R² 0,31). La comparaison complète avec le modèle ci-dessous est dans `rapport/Rapport_final.pdf`.

Nous réutilisons le nettoyage (`AirbnbB.preparerDonnees`) et le pipeline du membre B
(`StringIndexer` → `Imputer` → `OneHotEncoder` → `VectorAssembler` → `RandomForestRegressor`, label
`price`), ainsi que le découpage du membre C (`AirbnbC.decouper` : 80 % entraînement / 20 % test,
puis validation prise dans l'entraînement, graine 42).

### Q7 — Grille de paramètres

Le modèle choisi étant une forêt aléatoire de régression, la grille porte sur ses hyperparamètres
principaux. Nous l'avons volontairement gardée petite (2 × 2 × 2 = **8 combinaisons**) pour un temps
d'exécution raisonnable en local :

```scala
new ParamGridBuilder()
  .addGrid(rf.numTrees, Array(20, 50))           // nombre d'arbres
  .addGrid(rf.maxDepth, Array(5, 10))            // profondeur maximale
  .addGrid(rf.minInstancesPerNode, Array(1, 5))  // taille minimale d'une feuille
  .build()
```

`minInstancesPerNode` remplace ici `maxBins` (utilisé dans l'atelier 4), car nos variables
catégorielles sont déjà encodées en one-hot et `maxBins` n'a donc presque pas d'effet ; limiter la
taille des feuilles réduit en revanche le sur-apprentissage sur les prix extrêmes.

### Q8 — Validation croisée avec la RMSE

`CrossValidator` (3 plis, graine 42) entraîne les 8 combinaisons sur les **données d'apprentissage**
(3 × 8 = 24 forêts) et les compare avec un `RegressionEvaluator` (métrique `rmse`). La validation et le
test ne sont jamais vus pendant cette étape.

| numTrees | maxDepth | minInstancesPerNode | RMSE moyenne (3 plis) |
|---|---|---|---|
| **50** | **10** | **5** | **421,00** |
| 50 | 5 | 5 | 423,42 |
| 20 | 10 | 5 | 424,08 |
| 20 | 5 | 5 | 425,35 |
| 50 | 5 | 1 | 430,78 |
| 50 | 10 | 1 | 432,95 |
| 20 | 5 | 1 | 434,46 |
| 20 | 10 | 1 | 438,82 |

Le meilleur modèle utilise le plus d'arbres et des feuilles d'au moins 5 annonces : les quatre meilleures
combinaisons ont toutes `minInstancesPerNode = 5`, qui empêche les arbres profonds d'apprendre les quelques
prix aberrants par cœur (avec `minInstancesPerNode = 1`, la profondeur 10 est même moins bonne que 5).

Évaluation du meilleur modèle :

| Jeu | RMSE | MAE | R² |
|---|---|---|---|
| Validation (719 annonces) | 214,69 | – | – |
| Test (917 annonces) | 175,32 | 94,03 | 0,193 |
| Référence (toujours prédire le prix moyen, 227,21 $) | 195,45 | – | – |

**Pourquoi les trois RMSE sont-elles si différentes ?** La RMSE élève les erreurs au carré : quelques prix
extrêmes suffisent à la faire monter. Les cinq annonces à 5 000 $ ou plus (jusqu'à 10 000 $) sont toutes dans
l'apprentissage, donc dans les plis de la validation croisée (RMSE de 421) ; la validation contient une annonce
à 4 000 $ (RMSE de 215) ; le prix le plus élevé du test est de 2 000 $ (RMSE de 175). Le classement des
combinaisons reste valable, car toutes sont évaluées sur les mêmes plis.

### Q9 — Prédictions du meilleur modèle

Extrait des prédictions sur le jeu de test (`erreur = prediction − price`) :

| id | Quartier | Type | Prix réel | Prédiction | Erreur |
|---|---|---|---|---|---|
| 100238132_22207774 | Downtown/Civic Center | Private room | 229,0 | 244,37 | 15,37 |
| 10024887_2277754 | Mission | Private room | 90,0 | 127,71 | 37,71 |
| 100586872_16376353 | Outer Sunset | Private room | 82,0 | 91,54 | 9,54 |
| 100800_1728497 | Western Addition | Entire home/apt | 750,0 | 453,95 | −296,05 |
| 1011441_18893442 | Western Addition | Entire home/apt | 300,0 | 383,70 | 83,70 |
| 10135_2188976 | Mission | Private room | 101,0 | 97,56 | −3,44 |
| 10226011_12679234 | Parkside | Entire home/apt | 179,0 | 236,99 | 57,99 |
| 10234050_21280829 | South of Market | Entire home/apt | 264,0 | 241,33 | −22,67 |
| 1023546_207980 | Noe Valley | Entire home/apt | 295,0 | 176,17 | −118,83 |
| 1032643_212783 | Haight Ashbury | Private room | 98,0 | 95,08 | −2,92 |

Prix moyen réel et prédit par type de logement (test) :

| Type | Annonces | Prix moyen réel | Prix moyen prédit |
|---|---|---|---|
| Entire home/apt | 550 | 281,07 | 292,03 |
| Private room | 351 | 123,55 | 134,43 |
| Shared room | 16 | 51,38 | 84,39 |

Variables les plus importantes de la forêt : `calculated_host_listings_count` (0,130), `longitude` (0,108),
`reviews_per_month` (0,107), `number_of_reviews` (0,105), `latitude` (0,098), `availability_365` (0,090),
puis le type « Entire home/apt » (0,075).

**Interprétation.** Le modèle fait mieux que la référence (RMSE 175,3 contre 195,4) et retrouve bien
la hiérarchie des prix selon le type de logement. Les prix courants (chambres privées, logements entre
100 $ et 300 $) sont estimés à quelques dizaines de dollars près, mais les logements chers sont sous-estimés
et les « Shared room » (seulement 16 annonces) surestimées. Le R² de 0,19 montre que les variables du jeu de
données (localisation, type, disponibilité, avis) n'expliquent qu'une partie du prix : la surface, le nombre
de chambres ou les équipements, absents du fichier, compteraient beaucoup.

**Limites et pistes.**
- Filtrer les prix aberrants (par exemple garder `price <= 1000`, le 99e centile) dans le nettoyage
  réduirait fortement la RMSE et l'écart entre validation croisée et test.
- Prédire `log(price)` au lieu de `price` limiterait l'effet des prix extrêmes.
- La grille reste petite ; avec plus de temps de calcul, on pourrait tester plus d'arbres et `subsamplingRate`.

---

## III. Détection d'intrusions — Job 5 et Job 6

> Les chiffres de cette section sont un instantané pris en cours d'exécution (2 000 événements).
> Le rapport final du groupe (`rapport/Rapport_final.pdf`) donne l'état final (3 100 messages, 587 alertes dans HDFS).

> Code : `src/main/scala/Job5Alertes.scala`, `src/main/scala/Job6Supervision.scala`,
> lancement : `scripts/lancer_job5_job6.sh job5|job6|producteur`.
> Environnement : Kafka 3.9 (localhost:9092), HDFS 3.3.6 (hdfs://localhost:9000, 1 DataNode),
> Spark 3.5 en local. Les deux jobs réutilisent le modèle final du Job 2 (`modele_final/modele`,
> forêt aléatoire) et la liste des variables `modele_final/features.txt`, exactement comme le Job 4.

### Architecture

```
Job3Producer ──► topic network-events (3 partitions)
                      │
                      ├──► Job5Alertes : désérialisation JSON → modèle → filtre "suspect"
                      │        ├──► topic intrusion-alerts (3 partitions)        [sink Kafka]
                      │        ├──► HDFS /user/ids/alerts/date=yyyy-MM-dd/*.parquet [sink fichier]
                      │        └──► console (preuve de fonctionnement)
                      │
                      └──► Job6Supervision : même lecture et même modèle
                               └──► 7 requêtes d'agrégation → récepteur memory → tableau de bord (spark.sql)
```

Le label n'est jamais envoyé par le producteur (le Job 3 le supprime) : en streaming, la prédiction
utilise uniquement les variables descriptives, avec le même `PipelineModel` (mêmes transformations
`StringIndexer`, `OneHotEncoder`, `VectorAssembler`, `StandardScaler`) que lors de l'apprentissage.

### Job 5 — Publication et stockage des alertes

Le Job 5 lit `network-events` (`format("kafka")`, `startingOffsets = earliest`), désérialise le JSON
avec `from_json` et le schéma du Job 4, écarte les événements invalides (identifiant, timestamp ou variable
manquants), applique le modèle et ne garde que les événements dont la classe prédite n'est pas `BENIGN`.

Chaque alerte contient les informations demandées : `event_id`, `timestamp` (date de l'événement),
`source_ip`, `destination_ip`, `protocol`, `type_intrusion` (classe prédite), `confiance` (probabilité
maximale donnée par la forêt aléatoire) et `recu_a` (instant de publication dans Kafka).

Trois requêtes streaming partagent ce même DataFrame d'alertes :

| Requête | Récepteur | Mode | Checkpoint |
|---|---|---|---|
| Publication | Kafka, topic `intrusion-alerts`, clé = `event_id`, valeur = JSON | append | `hdfs:///user/ids/checkpoints/alertes_kafka` |
| Historique | fichiers parquet dans `hdfs:///user/ids/alerts`, `partitionBy("date")` | append | `hdfs:///user/ids/checkpoints/alertes_hdfs` |
| Contrôle | console | append | – |

**Organisation des fichiers.** Les alertes sont rangées par date de l'événement
(`date=2017-07-04`, `date=2017-07-05`, …) : pour consulter les attaques d'un jour, Spark ne lit que le
dossier correspondant (*partition pruning*). Le dossier `_spark_metadata` du récepteur fichier garde la
liste des fichiers validés, ce qui rend l'écriture HDFS *exactly-once*.

**Checkpoint durable.** Les checkpoints sont dans HDFS et non sur le disque local : en cas d'arrêt, chaque
requête reprend aux offsets Kafka déjà validés. Nous l'avons vérifié : relancé après un arrêt, le Job 5 a
repris à l'offset 1 400 et n'a traité que les 600 nouveaux événements. La publication Kafka est
*at-least-once* (une alerte peut être republiée après une panne) ; `event_id` sert alors de clé de
dédoublonnage côté consommateur.

**Résultats (preuves).** Exemple de message lu dans `intrusion-alerts` avec `kafka-console-consumer` :

```json
{"event_id":"9bb4ed8f…","timestamp":"2017-07-07T16:16:00.000Z","source_ip":"172.16.0.1",
 "destination_ip":"192.168.10.50","protocol":6,"type_intrusion":"DDoS","confiance":1.0,
 "recu_a":"2026-12-26T17:59:43.606Z"}
```

![Alertes lues dans le topic intrusion-alerts](images/kafka_consumer_alertes.png)
*Figure 1 : alertes publiées par le Job 5, lues avec `kafka-console-consumer`.*

Contenu de HDFS après les exécutions (`hdfs dfs -count /user/ids/alerts/date=*`) :

| Dossier | Fichiers |
|---|---|
| `date=2017-07-04` | 3 |
| `date=2017-07-05` | 54 |
| `date=2017-07-06` | 2 |
| `date=2017-07-07` | 64 |

![Dossiers des alertes dans HDFS](images/hdfs_alertes_dossiers.png)
*Figure 2 : `/user/ids/alerts` dans l'interface web HDFS : un dossier par date d'événement, plus `_spark_metadata`.*

![Fichiers parquet d'une date](images/hdfs_alertes_fichiers.png)
*Figure 3 : fichiers parquet de `date=2017-07-04` (réplication 1, un seul DataNode).*

Le topic `intrusion-alerts` contient 530 alertes réparties sur ses 3 partitions (214 / 136 / 180).
La répartition des dates correspond au calendrier du jeu CICIDS2017 : les attaques DoS sont le mercredi
5 juillet, DDoS et PortScan le vendredi 7 juillet.

**Temps de traitement des micro-batchs (Spark UI, onglet Structured Streaming).** Sur une exécution de
9 min 54 s avec un producteur à 300 ms (≈ 3,3 événements/s), le Job 5 a terminé 62 micro-batchs. Le premier
a rattrapé l'historique du topic (≈ 2 000 événements, ≈ 5,5 s) ; ensuite, chaque micro-batch dure entre
1 et 1,5 s, nettement moins que le trigger de 5 s : le système n'accumule donc pas de retard.

![Statistiques de la requête streaming du Job 5](images/spark_ui_job5_streaming.png)
*Figure 4 : débit d'entrée, débit de traitement et durée des micro-batchs du Job 5.*

### Job 6 — Agrégations temporelles et supervision

Le Job 6 relit `network-events`, applique la même classification, puis lance **7 requêtes** vers le
récepteur `memory` (chaque résultat devient une table interrogeable par son `queryName`). Toutes les
20 secondes, le programme interroge ces tables avec `spark.sql` et affiche le tableau de bord.
Ces requêtes n'ont pas de checkpoint : le récepteur `memory` garde ses résultats en mémoire et Spark
refuse de reprendre une telle requête depuis un checkpoint. À chaque lancement, le Job 6 recalcule donc
son tableau de bord depuis le début du topic (`startingOffsets = earliest`). La persistance durable est
assurée par le Job 5 (alertes dans HDFS).

**Choix du temps de référence.** Les fenêtres utilisent `recu_a`, le timestamp du message Kafka
(instant de publication). Le timestamp d'origine (2017) ne convient pas ici : le producteur mélange les
événements (`orderBy(rand)`), ils arrivent donc dans le désordre sur plusieurs jours, et un watermark
sur cette colonne rejetterait la majorité d'entre eux comme « en retard ».

| # | Analyse demandée | Opération | Mode |
|---|---|---|---|
| 1 | Suspects par fenêtre de 10 s | `withWatermark("recu_a", "10 seconds")` + `window(recu_a, "10 seconds")` (tumbling) | append |
| 2 | Évolution des alertes | `window(recu_a, "30 seconds", "10 seconds")` (sliding) | complete |
| 3 | Alertes par catégorie prédite | `groupBy("predicted_label")` sur les suspects | complete |
| 4 | Suspects par IP source | `groupBy("source_ip")` sur les suspects | complete |
| 5 | Normaux / suspects | `groupBy(window(10 s), statut)` | complete |
| 6 | Total analysé | `groupBy().count()` (agrégation globale) | complete |
| 7 | Répartition des intrusions | `groupBy(statut, predicted_label)` + pourcentage en SQL | complete |

**Watermark.** La requête 1 est en mode *append* : une fenêtre n'est écrite qu'une fois fermée, c'est-à-dire
quand le watermark (plus grand `recu_a` vu − 10 s) dépasse sa fin. À la fin de notre exécution, le dernier
événement datait de 18:19:17, le watermark valait donc 18:19:07 : les fenêtres [18:19:00 – 18:19:10[ et
suivantes n'apparaissaient pas encore. Elles auraient été émises à l'arrivée de nouveaux événements. Le
watermark permet aussi à Spark de supprimer l'état des fenêtres fermées. Les autres requêtes, en mode
*complete*, réaffichent toute la table à chaque micro-batch.

![Les 7 requêtes du Job 6](images/spark_ui_job6_requetes.png)
*Figure 5 : les 7 requêtes de supervision du Job 6, actives dans l'interface Spark.*

**Résultats sur 2 000 événements analysés** (4 publications successives du producteur) :

| Statut | Catégorie | Événements | % |
|---|---|---|---|
| normal | BENIGN | 1 622 | 81,10 |
| suspect | DoS Hulk | 152 | 7,60 |
| suspect | DDoS | 110 | 5,50 |
| suspect | PortScan | 87 | 4,35 |
| suspect | DoS GoldenEye | 15 | 0,75 |
| suspect | DoS Slowhttptest | 7 | 0,35 |
| suspect | FTP-Patator | 4 | 0,20 |
| suspect | DoS slowloris | 3 | 0,15 |

- **Suspects par IP source** : 172.16.0.1 (375 alertes) et 192.168.10.16 (3). Dans CICIDS2017,
  172.16.0.1 est l'adresse par laquelle passent les attaques venant de l'extérieur (pare-feu NAT) : les
  alertes sont donc concentrées sur une seule source, ce qui est attendu.
- **Normaux / suspects par fenêtre de 10 s** : avec un intervalle de 100 ms, chaque fenêtre pleine contient
  environ 100 événements, dont 15 à 25 suspects (par exemple 79 normaux et 21 suspects pour
  [18:18:20 – 18:18:30[).
- **Évolution des alertes (fenêtre de 30 s)** : on voit les « vagues » correspondant à chaque exécution du
  producteur, avec un maximum de 59 alertes sur [18:18:40 – 18:19:10[.

### Partitions des topics et parallélisme

Les deux topics ont **3 partitions** (`--partitions 3 --replication-factor 1`, un seul broker) :

- La source Kafka de Spark crée **une tâche par partition** à chaque micro-batch : avec 3 partitions, les
  3 tâches de lecture et de prédiction tournent en parallèle sur les cœurs disponibles (`local[*]`). Avec une
  seule partition, toute la lecture passerait par une seule tâche.
  La figure 7 le montre : l'étape de lecture d'un micro-batch compte 3 tâches, une par partition
  (4, 4 et 5 événements), exécutées en même temps.
- Le producteur utilise `event_id` comme clé : le hachage de la clé répartit les messages de façon équilibrée.
  Les offsets mesurés sur `network-events` (663 / 653 / 684) et `intrusion-alerts` (214 / 136 / 180) le
  confirment.
- Nous gardons 3 partitions (et `spark.sql.shuffle.partitions = 3`), car c'est suffisant pour un débit de
  10 événements/s sur une machine locale. Plus de partitions augmenterait le parallélisme possible, mais aussi
  le nombre de petits fichiers écrits dans HDFS et le coût de planification de chaque micro-batch. Le
  facteur de réplication est 1, car il n'y a qu'un broker.

![Topic intrusion-alerts : 3 partitions](images/kafka_topic_partitions.png)
*Figure 6 : description du topic `intrusion-alerts` (3 partitions, réplication 1).*

![Trois tâches par micro-batch](images/spark_ui_job5_taches.png)
*Figure 7 : une étape de lecture du Job 5 : 3 tâches, une par partition Kafka.*

### Limites

- **Petits fichiers** : un trigger de 5 s produit beaucoup de petits fichiers parquet (54 pour le 5 juillet).
  Un trigger plus long ou un compactage périodique (relecture et réécriture avec `coalesce`) réduirait leur nombre.
- **Kafka at-least-once** : après une panne, une alerte peut être republiée ; le dédoublonnage se fait sur `event_id`.
- **Coût du Job 6** : chacune des 7 requêtes relit le topic et refait la prédiction. Pour un vrai déploiement,
  le Job 6 pourrait plutôt lire un topic d'événements déjà classés.
- **HDFS** : les jobs écrivent sous l'identité `hduser` (`HADOOP_USER_NAME`, authentification simple sans Kerberos).

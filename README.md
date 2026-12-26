# Analyse de sentiments de tweets en temps réel (Big Data Avancé)

Projet du cours Big Data Avancé (Polytech Internationale). On classe 1,6 million de tweets en positif ou négatif, d'abord en traitement par lots (HDFS, Pig, Hive, Spark MLlib), puis sur un flux simulé (Kafka, Spark Structured Streaming). Un petit tableau de bord Streamlit affiche les résultats.

Le flux n'est pas une vraie source en direct : un script Python rejoue le jeu de données dans Kafka. Le reste de la chaîne se comporte comme en production.

## Les données

Sentiment140 : 1 600 000 tweets de 2009 en anglais, environ 238 Mo. Les étiquettes (0 = négatif, 1 = positif) viennent des émoticônes des tweets, pas d'une annotation humaine. Le jeu n'est pas dans ce dépôt, il faut le télécharger.

## Comment ça marche

```
CSV -> HDFS -> Pig (nettoyage) -> HDFS -> Hive (SQL, ORC)
                                     |
                                     +-> Spark MLlib (TF-IDF + régression logistique) -> modèle dans HDFS

producer.py -> Kafka (topic tweets) -> Spark Structured Streaming -> HDFS (Parquet) + Kafka (topic predictions)
                                                                              |
                                                                              +-> export CSV -> Streamlit
```

Tout tourne dans 7 conteneurs Docker sur une seule machine : namenode, datanode, Hive (serveur, métastore, PostgreSQL), Spark et Kafka.

| Outil | Version | Ce qu'il fait ici |
|---|---|---|
| Hadoop / HDFS | 2.7.4 | stockage des données, des modèles et des prédictions |
| Pig | 0.17.0 | nettoyage des tweets (minuscules, liens, mentions, ponctuation) |
| Hive | 2.3.2 | requêtes SQL et conversion en ORC |
| Spark MLlib | 3.5.3 | entraînement du modèle |
| Kafka | 3.7.0 (KRaft) | file de messages pour le flux |
| Spark Structured Streaming | 3.5.3 | application du modèle au flux |
| Streamlit | | tableau de bord |

## Résultats

| Étape | Résultat |
|---|---|
| Pig | 1 596 370 tweets conservés en 36 s |
| Hive | texte 177 Mo, ORC 63 Mo |
| Entraînement | 1 277 316 tweets d'entraînement, 319 054 de test |
| Régression logistique | accuracy 0,7721 sur le test |
| Naive Bayes | accuracy 0,7515 sur le test |
| Kafka | 1 600 000 messages reçus, aucun perdu |
| Streaming | 1 596 370 prédictions en environ 4 minutes |

L'accuracy du streaming (0,8037) est plus haute que celle du test parce que le flux rejoue aussi les 80 % de tweets vus à l'entraînement. La mesure à retenir est 0,7721.

J'ai aussi refait l'entraînement avec pandas et scikit-learn sur ma machine : 16,2 s contre 38,2 s pour Spark sur 100 % des données. À 238 Mo, une seule machine suffit et va plus vite. Dans ce projet, Spark et Kafka servent surtout pour le flux continu et la reprise après arrêt (checkpoints, offsets), pas pour la vitesse.

## Lancer le projet

Prérequis : Docker Desktop (WSL2, environ 8 Go de mémoire), Python 3 pour le tableau de bord.

1. Placer `training.1600000.processed.noemoticon.csv` dans `data/` et `pig-0.17.0.tar.gz` dans `pig/`.
2. Démarrer les conteneurs :
   ```
   docker compose up -d
   ```
   Au premier lancement, initialiser le métastore Hive :
   ```
   docker compose run --rm hive-metastore /opt/hive/bin/schematool -dbType postgres -initSchema
   ```
3. Charger les données et nettoyer :
   ```
   docker exec namenode hdfs dfs -mkdir -p /data/raw
   docker exec namenode hdfs dfs -put /data/training.1600000.processed.noemoticon.csv /data/raw/
   docker exec namenode tar xzf /pig/pig-0.17.0.tar.gz -C /pig
   docker exec namenode /pig/pig-0.17.0/bin/pig -x mapreduce -param INPUT=hdfs://namenode:9000/data/raw/training.1600000.processed.noemoticon.csv -param OUTPUT=hdfs://namenode:9000/data/clean /pig/clean_tweets.pig
   ```
4. Créer les tables Hive (scripts `hive/01` à `04`) :
   ```
   docker exec -it hive-server beeline -u jdbc:hive2://localhost:10000 -f /hive/01_create_tables.hql
   ```
5. Entraîner le modèle :
   ```
   docker exec -it spark /opt/spark/bin/spark-submit --master local[*] --driver-memory 4g /spark/train.py 1.0
   ```
6. Créer les topics Kafka, envoyer le flux et le traiter :
   ```
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic tweets --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic predictions --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
   docker exec spark python3 /spark/producer.py 0 0
   docker exec -it spark /opt/spark/bin/spark-submit --master local[*] --driver-memory 4g --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/spark/ivy /spark/stream.py once
   ```
7. Tableau de bord :
   ```
   docker exec -it spark /opt/spark/bin/spark-submit --master local[*] /spark/export_dashboard.py
   python -m streamlit run dashboard/app.py
   ```

Pour voir le flux défiler en direct, lancer `stream.py live` dans un terminal et `producer.py 50 3000` dans un autre.

## Contenu du dépôt

```
docker-compose.yml, hadoop-hive.env   les 7 services
pig/        clean_tweets.pig, word_freq.pig
hive/       01_create_tables.hql ... 04_orc.hql
spark/      train.py, producer.py, stream.py, check_stream.py, export_dashboard.py
baseline/   baseline_pandas.py (comparaison sur une seule machine)
dashboard/  app.py (Streamlit)
```

## Limites

- Le flux est simulé.
- Le modèle compte les mots sans tenir compte de leur ordre : il rate la négation et l'ironie.
- Il a appris sur des tweets de 2009. Sur des messages récents, il sera moins fiable.
- Les étiquettes viennent des émoticônes, elles contiennent donc du bruit.
- Un seul datanode et Spark en mode local : le passage à l'échelle n'est pas mesuré.

## Auteure

Wissal Ait Brahim, ingénieure Big Data & Business Intelligence (Polytech Internationale).

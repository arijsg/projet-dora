# Projet 08 - Industrialisation du fil rouge DORA

Chaîne Big Data sur 900 000 logs applicatifs (décembre 2025 à février 2026) :
HDFS → Spark → Hive → HBase.

| Partie | Contenu | État |
|---|---|---|
| 1 | Chargement HDFS, qualité, enrichissement Spark, audit | faite |
| 2 | Indicateurs et incidents Spark, tables et requêtes Hive | à faire |
| 3 | HBase, lancement complet, présentation | à faire |

Voir [la répartition](docs/repartition.md) et [les choix de la partie 1](docs/partie1-spark.md).

## Lancer la partie 1 sur Docker

Démarrer le conteneur du TP 01, puis depuis la racine de ce dépôt, sur la machine hôte :

```bash
docker exec tp-hadoop mkdir -p /home/hadoop/projet-dora
docker cp . tp-hadoop:/home/hadoop/projet-dora
docker cp <chemin>/08-dora-industrialisation/datalake tp-hadoop:/home/hadoop/datalake
docker exec tp-hadoop chown -R hadoop:hadoop /home/hadoop/projet-dora /home/hadoop/datalake
docker exec -it --user hadoop tp-hadoop bash
```

Dans le conteneur :

```bash
cd ~/projet-dora
bash scripts/load_hdfs.sh ~/datalake     
bash scripts/run_events.sh --start-date 2026-01-01 --end-date 2026-01-02 
bash scripts/run_events.sh           
```

Vérifier :

```bash
hdfs dfs -ls /user/$(whoami)/datalake/processed/events | head
hdfs dfs -cat '/user/'$(whoami)'/datalake/audit/runs/*/part-*'
```

Sur le cluster : copier le dépôt avec `scp`, charger `/etc/profile.d/hadoop.sh` et
`spark.sh`, puis lancer les mêmes scripts, par exemple avec `SHUFFLE_PARTITIONS=32`.

## Tests

Sur une machine avec Java 11 ou 17 et Python 3.10 ou 3.11 :

```bash
pip install pyspark==3.5.8 pytest
pytest
```

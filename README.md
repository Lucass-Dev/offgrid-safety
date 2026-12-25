# Beacon — Off-Grid Safety

**Dans une zone sans réseau mobile, puis-je sortir en sécurité et appeler les secours ?**

Beacon repère les zones blanches de France métropolitaine et de Corse (cellules de 3 km dont le centre est à plus de 5 km de toute antenne 4G, 1 105 au 24 décembre 2026) et leur donne, heure par heure sur 24 h, un statut **GO**, **PRUDENCE** ou **NO_GO** avec ses raisons. Il croise antennes, couverture officielle, météo, vigilance, relief, satellites d'urgence et ciel. Un modèle de machine learning indique en plus quel opérateur a le plus de chances de capter, et vers où marcher.

Projet Big Data ISEP (II.2314 / II.2414) — Ewen Nocart et Lucas Liger.

- [Démarrage rapide](#démarrage-rapide)
- [Clés API et configuration](#clés-api-et-configuration)
- [Lancer et suivre le DAG](#lancer-et-suivre-le-dag)
- [Architecture](#architecture)
- [Site web](#site-web)
- [Dashboards Kibana](#dashboards-kibana)
- [Règles de décision](#règles-de-décision)
- [Machine learning](#machine-learning)
- [Qualité, monitoring et alerting](#qualité-monitoring-et-alerting)
- [Dépannage](#dépannage)
- [Sources et licences](#sources-et-licences)

## Démarrage rapide

**Prérequis**

- Docker avec Compose v2 ;
- un processeur x86-64 (Intel / AMD), ou un Mac Apple Silicon avec Docker Desktop : l'image Hadoop n'existe qu'en x86-64, Docker Desktop l'émule ;
- **au moins 10 Go de mémoire pour Docker** (Docker Desktop : *Settings → Resources → Memory*). En dessous, Spark ou Elasticsearch peuvent être arrêtés par manque de mémoire ;
- une connexion Internet ;
- environ 30 Go d'espace disque libre ;
- les ports 5601, 8020, 8080, 8088, 9200, 9864, 9865 et 9870 libres.

```bash
git clone https://github.com/Lucass-Dev/offgrid-safety.git
cd offgrid-safety
docker compose up -d
```

C'est tout : **aucune clé à configurer, le DAG démarre seul au premier lancement**, et les dashboards Kibana sont créés automatiquement. La première commande construit aussi l'image Airflow et télécharge les autres : compter plusieurs minutes.

Un run complet dure environ 25 minutes sur un MacBook Air. Le premier est plus long : il télécharge aussi la couverture ARCEP (environ 2 Go, une fois par trimestre).

Quand les 36 tâches sont vertes dans Airflow, ouvrir **http://localhost:8088** : le site affiche le résultat.

| Service | Adresse | Identifiants |
|---|---|---|
| **Site Beacon** | http://localhost:8088 | aucun |
| Airflow | http://localhost:8080 | `admin` / `admin` |
| Kibana (dashboards) | http://localhost:5601/app/dashboards | aucun |
| Elasticsearch | http://localhost:9200 | aucun |
| HDFS (NameNode) | http://localhost:9870 | aucun |

Ces accès sans protection sont prévus pour un usage local uniquement.

## Clés API et configuration

**Aucune clé n'est obligatoire.** Les huit sources sont accessibles sans compte. Pour changer un réglage, copier le modèle puis remplir la ligne voulue ; toutes les variables sont facultatives :

```bash
cp .env.example .env
```

| Variable | Rôle | Sans cette variable |
|---|---|---|
| `METEOFRANCE_API_KEY` | Vigilance en temps réel. Clé gratuite à créer sur [portail-api.meteofrance.fr](https://portail-api.meteofrance.fr), API « Vigilance » | Archive publique data.gouv.fr (bulletin du matin) |
| `METEOFRANCE_APPLICATION_ID` | Autre mode d'authentification du même portail (OAuth2) | Idem |
| `ALERT_WEBHOOK_URL` | Envoie les alertes sur Slack, Discord ou Mattermost | Alertes dans les logs et dans Kibana |
| `RAW_RETENTION_DAYS` | Supprime les fichiers bruts plus vieux que N jours (jamais les tables ni les résultats) | `0` : tout est gardé |
| `DAG_PAUSED_UPON_CREATION` | `true` pour que le DAG ne démarre pas seul : il faut alors l'activer dans Airflow, un run déclenché en pause reste en attente | `false` |

Après une modification de `.env` : `docker compose up -d`. Le fichier `.env` est ignoré par Git et ne doit jamais être commité.

## Lancer et suivre le DAG

Le DAG `offgrid_safety_datalake` compte 36 tâches. Il part **chaque jour à 8 h (heure de Paris)**. Si la machine était éteinte à 8 h, le run du jour part au redémarrage ; les jours manqués ne sont pas rejoués.

La machine doit rester éveillée pendant le run : une mise en veille interrompt les téléchargements et peut faire échouer des tâches.

**Depuis l'interface** : ouvrir http://localhost:8080, choisir `offgrid_safety_datalake`, puis *Trigger*.

**En ligne de commande** :

```bash
docker compose exec airflow airflow dags trigger offgrid_safety_datalake
docker compose exec airflow airflow dags list-runs offgrid_safety_datalake
```

Un seul run s'exécute à la fois : un run déclenché pendant un autre attend son tour. Si une tâche n'aboutit pas, `pipeline_metrics` enregistre quand même les mesures, puis met le run en échec.

**Relancer un run** : dans Airflow, ouvrir le run puis *Clear*. Chaque run a un horodatage UTC unique (`ingest_ts`) et chaque tâche Spark remplace uniquement la partition de ce run : une relance réécrit les données au lieu de les ajouter. Pour le vérifier, lancer la deuxième commande avant et après la relance, avec un horodatage donné par la première : les nombres de lignes ne changent pas et il n'y a aucun doublon.

```bash
curl -s http://localhost:8088/api/runs
docker compose exec -T -w /opt/airflow/plugins airflow python -m quality.idempotence 20261225T070000Z | grep IDEMPOTENCE
```

**Dates passées** : la météo et la vigilance existent en archive, mais les antennes et les orbites sont toujours celles du jour du téléchargement. Un run sur une date ancienne n'est donc qu'approché.

**Arrêter** :

```bash
docker compose down       # conserve les données HDFS et Elasticsearch
docker compose down -v    # supprime aussi toutes les données
```

## Architecture

```mermaid
flowchart LR
  S[8 sources ouvertes] --> I[Ingestion<br/>Python]
  I --> R[(raw<br/>HDFS)]
  R --> F[(formatted<br/>Delta)]
  F --> U[(usage<br/>Beacon, ML)]
  F --> E[(Elasticsearch)]
  U --> E
  E --> K[Kibana]
  U --> W[Site web]
  R -. orbites .-> P[Producteur SGP4] --> Q[[Kafka]] --> C[Consommateur] --> E
```

| Étape | Tâches | Rôle |
|---|---|---|
| Ingestion | 8 `ingestion_*` | Télécharge les sources telles quelles. Open-Meteo et IGN attendent l'ANFR, qui définit les zones blanches |
| Raw | `transfer_to_hdfs` | Copie les fichiers bruts dans HDFS |
| Formatted | 8 `format_*_delta` | Nettoie, type, passe les dates en UTC et écrit en Delta Lake (Parquet) |
| Barrière qualité | `quality_gate` | Contrôle les 8 sources ; une donnée fausse arrête le run avant les croisements |
| Usage | `combine_ign_relief`, `combine_arcep_cells`, `combine_beacon`, `ml_arcep_operateurs` | Croise les sources, calcule les statuts, entraîne le modèle |
| Indexation | 11 `index_*` | Envoie les résultats dans Elasticsearch |
| Contrôle | `quality_report`, `export_site`, `pipeline_metrics` | Contrôle les données, exporte le résultat pour le site, mesure le run |

**Technologies** : Airflow 3.4, HDFS (Hadoop 3.5, 1 NameNode et 2 DataNodes, réplication 2), Spark 3.5 et Delta Lake 3.2, Elasticsearch et Kibana 8.15, Kafka 3.9 (KRaft).

### Organisation du data lake

```text
hdfs://namenode:8020/datalake/
├── raw/<source>/<entité>/<run>/                  fichiers d'origine + _manifest.json
├── formatted/<source>/<entité>/ingest_ts=<run>/  tables Delta
│       anfr/antennes        openmeteo/previsions   ign/altimetrie   arcep/couverture
│       vigilance/cartes     celestrak/orbites      vizier/etoiles   jpl/ephemerides
└── usage/
    ├── ign/relief/                      relief et horizon par cellule
    ├── arcep/cells_coverage/            couverture 4G par cellule et par opérateur
    ├── beacon/cells_hourly/             statut par cellule et par heure
    ├── ml/arcep_operateurs/             prédictions, conseils de marche, métriques, modèle
    └── web/runs/<run>.json              résultat du run, lu par le site
```

Convention : `<couche>/<source>/<entité>/<version>/`. `<run>` est l'horodatage UTC du run, par exemple `20261224T070000Z`.

### Organisation du dépôt

```text
airflow/dags/       le DAG
airflow/plugins/    ingestion, formatting, combination, ml, indexing, quality, monitoring, export
elk/kibana/         création automatique des dashboards
streaming/          producteur et consommateur Kafka
web/                site Beacon et son petit serveur
hadoop/config       configuration HDFS
docker-compose.yml  tous les services
```

## Site web

http://localhost:8088 affiche le dernier run lu dans HDFS et passe seul au run suivant. On choisit un département, on déplace l'heure, et on voit le statut de chaque zone, sa raison principale, le conseil de marche et les satellites atteignables.

- La couleur indique le danger, pas le réseau : toutes les zones affichées sont loin d'une antenne 4G.
- La position des satellites est recalculée en direct dans le navigateur à partir des orbites du run, avec le relief IGN autour de chaque zone.
- La météo est une prévision, pas une mesure.

Pour réexporter un run : `docker compose exec -T -w /opt/airflow/plugins airflow python -m export.web_runs --run 20261225T070000Z`

## Dashboards Kibana

Ils sont tous préfixés par « Offgrid Safety — ». Les principaux :

| Dashboard | Contenu |
|---|---|
| [Beacon (zones blanches)](http://localhost:5601/app/dashboards#/view/offgrid-beacon) | Résultat principal : carte et statuts |
| [ML couverture opérateurs](http://localhost:5601/app/dashboards#/view/offgrid-ml-arcep) | Opérateur recommandé, où marcher, modèles et baselines |
| [Satellites en temps réel](http://localhost:5601/app/dashboards#/view/offgrid-live) | Positions reçues par Kafka toutes les 30 s |
| [Qualité des données](http://localhost:5601/app/dashboards#/view/offgrid-quality) | Contrôles par source |
| [Monitoring du pipeline](http://localhost:5601/app/dashboards#/view/offgrid-monitoring) | Durées, états, volumes |
| [Alertes du pipeline](http://localhost:5601/app/dashboards#/view/offgrid-alerts) | Échecs et relances |

S'y ajoutent le relief IGN, le détail des antennes ANFR et un dashboard de suivi par source. Pour les recréer : `docker compose run --rm kibana-init`.

## Règles de décision

Pour chaque cellule et chaque heure, une seule raison **NO_GO** suffit à donner NO_GO ; sinon, une seule raison **PRUDENCE** suffit à donner PRUDENCE ; sinon, le statut est GO.

| Critère | PRUDENCE | NO_GO |
|---|---|---|
| Rafales | ≥ 50 km/h | ≥ 70 km/h |
| Pluie | ≥ 1 mm/h | ≥ 4 mm/h |
| Visibilité | < 5 km | < 1 km |
| Température | ≤ −10 °C | |
| Temps | | Orage ou précipitations fortes |
| Vigilance Météo-France | Orange | Rouge |
| Satellites d'urgence | Aucun assez haut dans le ciel (10°, ou 5° pour les géostationnaires) | |
| Nuit | Aucun repère céleste utilisable | |

**Limites**

- Globalstar et Iridium comptent à partir de 10° de hauteur et seulement sur leur orbite de service. Inmarsat (hors Inmarsat 5, réservés à l'internet à haut débit) et Alphasat, géostationnaires, comptent dès 5° : ils sont toujours visibles en France, donc le critère satellite ne change presque jamais le statut.
- Le statut ne tient pas compte du relief qui cache un satellite ; le site, lui, l'indique.
- L'état de la neige et des sentiers n'est pas connu. Le risque d'avalanche n'entre que par la vigilance du département.

Beacon est un projet étudiant : il ne remplace ni les bulletins officiels, ni l'avis de professionnels de la montagne. En cas d'urgence, appeler le 112.

## Machine learning

`ml_arcep_operateurs` (Spark MLlib) prédit le niveau de couverture 4G déclaré à l'ARCEP pour Orange, SFR, Free et Bouygues, à partir des antennes ANFR et du relief IGN uniquement. Il évalue ensuite 144 points situés entre 0,5 et 3 km de chaque cellule pour conseiller où marcher.

L'évaluation utilise une validation croisée à 5 plis **par département** : le modèle est toujours testé sur des départements absents de son entraînement.

| Mesure (run du 24 décembre 2026, 1 105 cellules) | Modèle (forêt aléatoire) | Meilleure règle simple |
|---|---|---|
| Niveau de couverture, F1 macro | **0,45** | 0,28 (paliers de distance) |
| Couvert ou non, ROC-AUC | **0,88** | 0,64 (paliers de distance) |
| Conseil de déplacement réussi, sans réseau sur place (188 cellules) | **51 %** | 39 % (paliers de distance), 30 % au hasard, 26 % vers l'antenne la plus proche |

**Limites** : la couverture ARCEP est théorique et déclarée par les opérateurs. Le conseil de déplacement est évalué entre cellules voisines (5 km au plus), pas par des mesures sur le terrain. Le choix de l'opérateur seul n'apporte qu'un gain faible (62,6 % contre 61,0 %).

## Qualité, monitoring et alerting

- **Barrière qualité** : `quality_gate` contrôle les 8 sources entre `formatted` et `usage`. Si une donnée est fausse (table vide, doublons, valeur impossible), le run s'arrête avant les croisements : le dashboard Beacon et le site gardent le dernier résultat valide.
- **Qualité** : `quality_report` contrôle volumes, fraîcheur, doublons, valeurs manquantes et valeurs plausibles (index `data-quality`).
- **Monitoring** : `pipeline_metrics` enregistre durées, états et volumes, même si une tâche a échoué (index `pipeline-metrics`).
- **Alerting** : chaque relance, chaque échec de tâche et chaque run en échec crée une alerte (index `pipeline-alerts`, webhook facultatif). Pour envoyer une alerte de test :

```bash
docker compose exec -T -w /opt/airflow/plugins airflow python -m monitoring.alerts
```

## Dépannage

| Symptôme | Solution |
|---|---|
| Une tâche Spark s'arrête brutalement, ou Elasticsearch redémarre | Donner au moins 10 Go de mémoire à Docker |
| `ingestion_celestrak_gp` attend 2 h avant de réessayer | Normal : CelesTrak limite les téléchargements à un toutes les 2 h |
| `ingestion_meteofrance_vigilance` échoue tôt le matin | Sans clé, le bulletin du jour n'est pas encore dans l'archive. Relancer après 8 h ou configurer une clé |
| `ingestion_open_meteo` échoue avec « Daily API request limit exceeded » | Quota gratuit atteint : 10 000 appels par jour, environ 2 240 par run, donc 4 runs par jour au plus. Reprendre le lendemain |
| L'ANFR ne répond pas | Le run reprend le dernier relevé complet s'il a moins de 14 jours (l'ANFR publie chaque semaine). Au tout premier lancement, il n'y en a pas : relancer le DAG plus tard |
| Site vide ou données anciennes | Le site attend la tâche `export_site`. Vérifier que le run est à 36 tâches réussies |
| Dashboard vide | Attendre la fin du premier run, puis élargir la période en haut à droite |
| L'historique Airflow a disparu | Il est perdu quand le conteneur est recréé ; les données HDFS, Elasticsearch et les fichiers bruts sont conservés. Le run du jour repart alors seul et réécrit ses propres données |

Logs d'un service : `docker compose logs -f airflow`

## Sources et licences

| Source | Données | Licence ou mention |
|---|---|---|
| [ANFR](https://data.anfr.fr) | Antennes mobiles | Licence Ouverte Etalab 2.0 |
| [ARCEP](https://www.arcep.fr) | Couverture 4G théorique | Licence Ouverte Etalab 2.0 |
| [IGN Géoplateforme](https://geoservices.ign.fr) | Altimétrie | Source : IGN |
| [Open-Meteo](https://open-meteo.com) | Prévisions horaires | CC BY 4.0, API gratuite pour un usage non commercial |
| [Météo-France](https://portail-api.meteofrance.fr) | Vigilance | Licence Ouverte Etalab 2.0 |
| [CelesTrak](https://celestrak.org) | Orbites des satellites | Source : CelesTrak |
| [Hipparcos, via VizieR](https://vizier.cds.unistra.fr) | Étoiles repères | CC BY-NC 3.0 IGO, Credit: ESA |
| [NASA/JPL](https://ssd.jpl.nasa.gov) | Éphéméride DE421 | Domaine public |

Le projet ne traite aucune donnée personnelle.

# SenPay – détection d'anomalies en temps réel sur des transactions mobile money

> **EN —** Streaming pipeline for a fictional Senegalese mobile money fintech: synthetic
> transactions → Kafka → Spark Structured Streaming → explainable fraud rules, per-minute KPIs and
> alerts in PostgreSQL, live Grafana dashboard; a daily PySpark batch on the Parquet archive feeds a
> compliance report in Power BI. **Work in progress: phases 0 to 5 of 0–9 done (design, infrastructure, data generator, first Spark consumer, stateless rules R2 and R3, windowed rule R1 and per-minute KPIs with a watermark); next: robustness (dead letter queue, Parquet archive).**

> ⚠️ **Données 100 % fictives.** SenPay est une fintech **fictive** ; aucune marque réelle n'est
> utilisée. Les identifiants (`U-000123`, `M-0042`, `A-0137`) ne ressemblent pas à des numéros de
> téléphone. Les règles, seuils et plafonds sont illustratifs : ce n'est ni un vrai système
> antifraude, ni une application de plafonds réglementaires.

## Objectif

Le mobile money est un moyen de paiement central au Sénégal. Une fraude repérée le lendemain, dans
un rapport batch, est en général déjà perdue. Le projet construit un pipeline de bout en bout qui :

- ingère un flux de transactions simulées en continu, avec l'ordre garanti par client ;
- détecte des comportements suspects avec des règles explicables : **rafale** de transferts,
  **montant anormal** par rapport à l'habitude du client, **gros montant de nuit** ;
- calcule des indicateurs par minute, par région et par canal, affichés en direct ;
- traite chaque jour l'archive de la veille en batch (agrégats, profils recalculés, rapport) ;
- **mesure** la détection (précision, rappel, latence) contre une vérité terrain que le générateur
  consigne à part, hors du message Kafka.

## Architecture cible

```mermaid
flowchart LR
    gen["Générateur Python<br/>horloge simulée, graine"] -- "clé = sender_id" --> tx[["Kafka : transactions<br/>3 partitions"]]
    gen -- "vérité terrain" --> pg
    tx --> sss["Spark Structured Streaming<br/>validation, règles, fenêtres"]
    sss -- "invalides" --> dl[["Kafka : dead_letter"]]
    sss --> pg[("PostgreSQL<br/>transactions, alerts, kpi_minute")]
    sss --> pq[("Archive Parquet")]
    pg --> graf["Grafana<br/>temps réel"]
    pq --> batch["PySpark batch<br/>par date simulée"]
    batch -- "profils, rapport" --> pg
    pg --> pbi["Power BI<br/>rapport conformité"]

    classDef enplace fill:#d1fadf,stroke:#1b7f3b;
    class gen,tx,dl,pg,sss enplace;
```

En vert : ce qui est en place à la fin de la phase 5 (le job Spark lit, valide, écrit en base,
applique R2 et R3, puis R1 et les indicateurs par minute en fenêtres avec watermark ;
`dead_letter` et archive Parquet viennent ensuite). Deux profils Docker Compose, jamais lancés
ensemble : `streaming` (Kafka, PostgreSQL et le générateur lancé sur l'hôte, puis Spark, Grafana)
et `batch` (PostgreSQL, puis Airflow et Spark batch).

## Avancement

| Phase | Contenu | État |
|---|---|:---:|
| 0 | Cadrage : schéma de l'événement, règles, mesure de la détection | ✅ |
| 1 | Socle : Kafka KRaft, PostgreSQL, topics, tables, versions figées, mémoire mesurée | ✅ |
| 2 | Générateur : horloge simulée, anomalies injectées, vérité terrain, retards, messages invalides | ✅ |
| 3 | Premier consommateur Spark : lecture, validation, écriture idempotente en base | ✅ |
| 4 | Règles sans état : montant anormal, gros montant de nuit | ✅ |
| 5 | Fenêtres : rafale, indicateurs par minute, watermark | ✅ |
| 6 | Robustesse : checkpoints, dead letter queue, archive Parquet | — |
| 7 | Batch PySpark quotidien et DAG Airflow | — |
| 8 | Grafana et rapport Power BI | — |
| 9 | CI, documentation, vidéo | — |

## Socle en place (phase 1)

| Élément | Détail |
|---|---|
| Kafka 4.3.2 | KRaft, un nœud (broker et contrôleur), tas de 512 Mo, création automatique des topics désactivée ; listeners `kafka:29092` (conteneurs) et `127.0.0.1:9092` (hôte) |
| Topics | `transactions` : 3 partitions, rétention 7 jours ; `dead_letter` : 1 partition, 7 jours ; créés par le conteneur ponctuel `kafka-init` (rejouable) |
| PostgreSQL 17.12 | port hôte **5434** (5432 = PostgreSQL local, 5433 = projet 1), volume nommé ; les 8 tables du projet créées par [`sql/init.sql`](sql/init.sql), avec les contraintes du schéma de l'événement |
| Contrôle | `make check` : lint, types (mypy strict), tests, puis [`scripts/check_infra.py`](scripts/check_infra.py) (ports publiés, topics, partitions, rétention, tables) |
| Sécurité locale | ports publiés sur `127.0.0.1` seulement ; variables préfixées `SENPAY_`, et `make` refuse de démarrer si une variable `SENPAY_*` ou `POSTGRES_*` est exportée dans le shell (elle écraserait `.env`) |
| Versions | figées dans [docs/versions.md](docs/versions.md), dont Spark 4.2.1, son connecteur Kafka et le pilote JDBC |
| Choix | justifiés dans [docs/choix-techniques.md](docs/choix-techniques.md) |

## Générateur (phase 2)

Le générateur produit un flux de transactions **fictives**, reproductible, avec des anomalies
injectées dont la liste (la vérité terrain) est écrite à part en base, jamais dans le message
Kafka. Il tourne sur l'hôte et envoie vers `127.0.0.1:9092`.

```bash
make generate ARGS="--seed 42 --start 2026-11-23T00:00:00Z --duration 1d --speed max --init-profiles"
```

| Option | Rôle |
|---|---|
| `--seed` | graine : même graine + mêmes paramètres = mêmes transactions |
| `--start`, `--duration` | plage simulée (`30min`, `2h`, `1d`, `30d`) ; refusée si elle finit dans le futur réel, ou si elle commence avant la fin du dernier run (`make reset` pour rejouer) |
| `--speed` | facteur de vitesse (`60` : 1 jour simulé en 24 min ; 10 min simulées durent 10 s) ou `max` (sans attente) |
| `--init-profiles` | écrit les 10 000 profils d'amorçage (`user_profiles`, source `GENERATEUR`) |
| `--dry-run --out run.jsonl` | sans Kafka ni base : écrit les émissions dans un fichier ; deux fichiers de même graine ont le même sha256 |

Paramètres (volumes, lois, taux) : [`config/generator.toml`](config/generator.toml), valeurs
illustratives. Les seuils des règles de détection n'y sont pas : générateur et règles sont
indépendants.

**Contenu d'un run** (graine 42, journée simulée du 23/11/2026, `--speed max`, 25/11/2026) :

| Mesure | Valeur |
|---|---|
| Messages envoyés (`nb_sent`) | **30 530** = somme des offsets de fin du topic (9 627 + 10 323 + 10 580) |
| Épisodes injectés | rafale 12 (95 transactions), montant anormal 45, nuit + gros montant 26, cash-out rapide 13 (26), changement de région 22 (44) ; chaque type → sa règle attendue (R1 à R5) |
| Messages en retard | 1 571 (5,15 %) de 10 s à 5 min ; 56 (0,18 %) de 15 à 30 min |
| Messages invalides | 135 (0,44 %), 8 motifs : JSON illisible, champ manquant, `schema_version` = 2, type inconnu, montant hors bornes, canal incohérent, destinataire = émetteur, `event_time` dans le futur |
| Profils d'amorçage | 10 000 |
| Durée | 1,7 s (≈ 18 000 msg/s, sans attente : mesure du générateur sur ce poste, pas du pipeline) |

- R4 et R5 sont **injectés mais pas détectés** au MVP : le rappel global restera sous 100 %.
- Une transaction d'épisode n'est jamais invalide ni très en retard : une non-détection doit
  venir de la règle, pas du générateur.
- Du trafic normal est généré **près des seuils** (presque-rafales de 5 transferts, gros montants
  de jour, montants de nuit juste sous 500 000, sorties à 6–9 × la médiane) pour que des faux
  positifs restent possibles.

Un message réel du topic (clé = `sender_id`, valeur = JSON v1) :

```bash
docker compose --env-file .env --profile streaming exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 \
  --topic transactions --partition 0 --offset 0 --max-messages 1 \
  --formatter-property print.key=true --formatter-property key.separator=" | "
```

```
U-000112 | {"schema_version":1,"transaction_id":"5e1439b7-193b-4a80-b5e5-c4c1e508166b","event_time":"2026-11-23T00:01:20.814Z","sender_id":"U-000112","receiver_id":"U-005719","type":"TRANSFER","amount_xof":1344,"region":"Diourbel","channel":"APP","agent_id":null}
```

**Limites du générateur**

- Données **100 % fictives** ; lois et taux illustratifs, pas des statistiques d'opérateur.
- **Circularité** : le générateur et les règles sont conçus par la même personne ; les mesures
  de détection montreront la cohérence du système, pas son efficacité sur de vraies fraudes.
- Profils d'amorçage calculés depuis les paramètres du générateur (médiane exacte de la loi de
  chaque client) : ils jouent l'historique d'un ancien système, jusqu'au premier batch.
- Pas de messages en double (producteur idempotent) ; pas de dédoublonnage à tester au MVP.
- Le motif « `event_time` dans le futur » dépend de l'heure réelle d'envoi : le `--dry-run`
  enregistre le décalage, pas la valeur.
- Deux runs de **même graine** produisent les mêmes `transaction_id` (tirés du flux « trafic »
  depuis son début) : le générateur refuse donc une graine déjà présente dans la base
  (`make reset`, ou une autre graine).

## Consommateur Spark (phase 3)

Un job **Spark Structured Streaming** lit le topic `transactions`, valide chaque message contre
le schéma v1 et écrit les transactions valides dans PostgreSQL. Il tourne dans le conteneur
`spark-streaming` (image `apache/spark:4.2.1`, Python 3.10, `local[4]`, driver 2 Go, limite
3 Go), lancé à part de `make up` :

```bash
make stream            # démarre le job (et construit l'image au premier lancement)
make stream-logs       # une ligne par micro-batch : lus, valides, insérés, invalides par motif
make stream-report     # chiffres du critère : envoyés = insérés + invalides, motifs, doublons
make stream-kill       # tue le job (SIGKILL) ; make stream le relance depuis son checkpoint
```

- **Validation en expressions Spark natives, sans UDF Python** : chaque message reçoit au plus
  un motif (`invalid_reason`), dans le même ordre de priorité que le validateur Python de
  référence. Un JSON illisible est repéré par `from_json` et sa colonne d'enregistrement corrompu ;
  tous les champs y sont lus en texte, pour qu'un champ mal typé ne passe pas pour un JSON illisible.
- **Écriture idempotente** : chaque micro-batch passe par une table de transit
  (`transactions_staging`), puis une seule transaction PostgreSQL fusionne dans `transactions`
  (`ON CONFLICT (transaction_id) DO NOTHING`), vide le transit et écrit le bilan du lot dans
  `stream_batches` (`ON CONFLICT (batch_id) DO NOTHING`). Un micro-batch rejoué après un arrêt
  brutal n'insère rien deux fois et ne réécrit pas son bilan.
- `ingested_at` = horodatage Kafka du message ; `kafka_partition` et `kafka_offset` sont gardés.
- Les invalides sont comptés par motif dans `stream_batches` ; la file `dead_letter` viendra en
  phase 6.

**Contrôles du 26/11/2026** (`make reset`, puis deux runs du générateur) :

| Contrôle | Résultat |
|---|---|
| Run A, arriéré : 30 530 messages (graine 42, `--speed max`), job démarré après coup | 7 micro-batchs (5 000 offsets au plus par lot) : 30 395 insérés + 135 invalides |
| Run B, en direct : 347 messages (graine 43, `--speed 60`, job allumé) | 3 micro-batchs pendant l'envoi (86, 176, 85 messages), 343 insérés + 4 invalides |
| Σ envoyés = transactions + invalides | **30 877 = 30 738 + 139** ; chaque message lu une fois (Σ `nb_lus` = 30 877) |
| Σ `nb_inseres` = `COUNT(transactions)` | 30 738 = 30 738 |
| Invalides par motif, générateur = consommateur | identiques sur les 8 motifs |
| Doublons ; restes dans la table de transit | 0 ; 0 |
| Job tué (SIGKILL), commit Spark du dernier lot retiré du checkpoint, job relancé | lot 9 rejoué : 0 inséré, bilan d'origine intact dans `stream_batches` (83 insérés, même `processed_at`), aucune erreur |
| Graine déjà utilisée dans la base | run refusé avant tout envoi (« faire make reset ») |
| Test de parité Spark ↔ validateur Python | 30 530 verdicts identiques sur le jour de référence, invalides compris |
| Mémoire du job | pic 1 731 MiB sur 3 Go ; ≈ 820 à 900 MiB au repos ([docs/memoire.md](docs/memoire.md)) |

## Règles R2 et R3 (phase 4)

Le job applique deux règles **sans état** à chaque micro-batch, en expressions Spark natives
(seuils illustratifs dans [`config/rules.toml`](config/rules.toml)) :

| Règle | Condition | Sévérité |
|---|---|---|
| R2 – montant anormal | sortie > 10 × la médiane du client (strict), ≥ 50 000 XOF, au moins 5 transactions dans son profil | HAUTE |
| R3 – nuit et gros montant | sortie > 500 000 XOF, heure de Dakar dans [01:00 ; 05:00[ (indépendante du fuseau de la session Spark) | MOYENNE |

- Les profils (`user_profiles`) sont **relus en base à chaque lot**, sans cache : un profil
  modifié est pris en compte au lot suivant (test d'intégration avec témoin positif).
- `alert_id` = SHA-256 de `R2|<transaction_id>` (ou R3) : un rejeu retombe sur la même alerte.
  `details` garde les valeurs et les seuils appliqués.
- Les alertes passent par une table de transit (`alerts_staging`) et sont fusionnées
  (`ON CONFLICT DO NOTHING`) **dans la même transaction** que les transactions et le bilan du
  lot ; `detected_at` = `clock_timestamp()`, l'heure réelle de l'écriture.

**Contrôles du 26/11/2026** (`make reset`, run A en arriéré, rejeu, run C en direct) :

| Contrôle | Run A : arriéré (graine 42, 30 530 messages) | Run C : en direct (graine 43, 1 journée à `--speed 60`, 24 min) |
|---|---|---|
| Rappel R2 (`MONTANT_ANORMAL`) | **45/45 (100 %)** | **59/59 (100 %)** |
| Rappel R3 (`NUIT_GROS_MONTANT`) | **26/26 (100 %)** | **17/17 (100 %)** |
| Alertes R2 : vrais / faux positifs | 229 : 70 / 159 (précision 30,6 %) | 224 : 78 / 146 (précision 34,8 %) |
| Alertes R3 : vrais / faux positifs | 26 : 26 / 0 | 17 : 17 / 0 |
| Latence `detected_at − ingested_at` (n, médiane, p95, max) | sans objet : messages en attente dans Kafka | R2 : 224, 5,16 s, **7,57 s**, 8,52 s ; R3 : 17, 5,24 s, **7,69 s**, 8,52 s |
| Durée des lots | — | médiane 2,05 s, max 4,55 s (291 lots) |
| Invariants (Σ `nb_sent` = transactions + invalides ; Σ `nb_lus` compté = Σ `nb_sent` ; doublons, transit) | 30 530 = 30 395 + 135 ; 30 530 ; 0 ; 0 | 61 063 = 60 766 + 297 (runs A + C) ; 61 063 ; 0 ; 0 |
| Invalides par motif, générateur = consommateur | identiques sur les 8 motifs (135) | identiques sur les 8 motifs (297 = 135 + 162) |

- **Vrai positif** = la transaction de l'alerte figure dans la vérité terrain, quel que soit le
  type d'épisode : R2 attrape aussi les gros montants de nuit (25 au run A, 17 au run C) et, au
  run C, 2 CASH_OUT d'épisodes « cash-out rapide » (R4), à 18,5 et 26,9 fois la médiane du client.
- **Précision de R3 à 100 % : un effet de construction**, pas une performance. Le générateur ne
  produit presque aucune sortie de nuit au-dessus de 500 000 XOF hors épisodes : ses montants de
  nuit « près du seuil » sont plafonnés à 500 000 (non inclus dans R3, strict), et ses gros
  montants hors épisodes sont tirés de jour. Sur de vraies données, R3 aurait des faux positifs.
- **Faux positifs de R2** : la queue des montants log-normaux (σ = 0,9 : ≈ 0,5 % des sorties
  dépassent 10 fois la médiane du client ; ratio médian des faux positifs ≈ 13) et les gros
  montants de jour du trafic près des seuils. Voulus par construction : le générateur laisse
  des faux positifs possibles (circularité, voir les limites).
- **Rejeu** : job tué (SIGKILL), commit Spark du dernier lot retiré du checkpoint, relance :
  0 alerte en double, `detected_at` et bilan du lot inchangés (empreinte des 255 alertes identique).
- **Profil modifié** : médiane 10 000 → alerte R2 en 3,6 s ; médiane passée à 100 000 en base →
  même montant, plus d'alerte, transaction en base en 5,3 s.
- Ces chiffres valident la cohérence du système, pas son efficacité sur de vraies fraudes.

## Rafale R1 et indicateurs par minute (phase 5)

Le job lance maintenant **trois requêtes** sur la même lecture du topic :

| Requête | Ce qu'elle fait | Pourquoi une requête à part |
|---|---|---|
| `raw` | validation, `transactions`, règles R2 et R3 (inchangée depuis la phase 4) | sans état : chaque lot se traite seul |
| `r1` | TRANSFER par client sur une fenêtre glissante de 2 min, pas de 30 s, watermark de 10 min, mode `update` → alerte R1 si plus de 5 transferts | agrégation **avec état** : elle doit garder les fenêtres ouvertes d'un lot à l'autre, ce que `foreachBatch` sans état ne sait pas faire |
| `kpi` | transactions valides par minute, région et canal, même watermark → `kpi_minute` | autre agrégation avec état, à d'autres clés et une autre fenêtre |

- Chaque requête a son checkpoint (`raw/`, `r1/`, `kpi/`) et son pool du planificateur FAIR,
  pour qu'un long lot de l'une ne bloque pas les autres. Une requête arrêtée arrête tout le job.
- R1 est écrit en **upsert monotone** : la première détection (`detected_at`) est gardée, le
  compteur ne peut que monter quand la rafale grossit (`last_updated_at`), un rejeu ancien est
  sans effet. `kpi_minute` ne peut que grossir (retards dans le watermark).
- Les paramètres qui façonnent l'état (fenêtres, watermark, partitions) sont empreints dans le
  checkpoint : s'ils changent, le job s'arrête et demande `make reset`.

**Run C de référence** (28/11/2026, graine 43, une journée simulée à `--speed 60`, 24 min, job allumé) :

| Règle | Rappel | Alertes : vrais / faux positifs | Précision | Latence n / médiane / p95 / max |
|---|---|---|---|---|
| R1 – rafale | **17/17 (100 %)** | 58 : 58 / 0 (5 alertes grossies) | 100 % | 58 / 4,72 s / **5,96 s** / 6,63 s |
| R2 – montant anormal | **59/59 (100 %)** | 224 : 78 / 146 | 34,8 % | 224 / 5,68 s / **8,43 s** / 10,67 s |
| R3 – nuit et gros montant | **17/17 (100 %)** | 17 : 17 / 0 | 100 % | 17 / 6,70 s / **8,67 s** / 10,21 s |

| Contrôle | Résultat |
|---|---|
| `kpi_minute` contre les transactions en base (sans watermark) | vérité 30 371, flux 30 333 : **écart 38 ≤ 47 événements très en retard**, 0 fenêtre surcomptée |
| Durée des lots (médiane / max) | raw 2,89 s / 7,45 s ; r1 0,90 s / 2,69 s ; kpi 1,17 s / 3,22 s |
| Débit de raw en rattrapage (run A, 30 530 messages, démarrage du job compris) | **634,6 msg/s** (7 lots en 48,1 s) |
| Rejeu (SIGKILL, commits retirés dans `r1/` et `kpi/`, relance) | contenu de `alerts`, `kpi_minute` et des bilans identique à un run sans interruption ; Spark ne rejoue que le dernier lot (2 213 fenêtres pour kpi, 3 pour r1) ; 0 doublon, 0 erreur |

**Limites de ces chiffres**

- **Précision de R1 à 100 % : un effet de construction.** Les presque-rafales du trafic près
  des seuils sont plafonnées à 5 transferts, juste sous le seuil. Distribution publiée (run C,
  expéditeurs hors épisode de rafale, maximum de TRANSFER dans une même fenêtre) : ≤ 3 : 5 749 ;
  4 : 0 ; 5 : 21 ; 6 et plus : 0. Sur de vraies données, R1 aurait des faux positifs.
- **L'écart de `kpi_minute` n'est pas déterministe d'un run à l'autre** : 33 puis 38 pour la
  même graine (27 et 28/11/2026). Qu'un événement très en retard soit jeté dépend du découpage
  en lots, donc du temps réel : le watermark appliqué à un lot vient des lots déjà terminés.
  L'invariant tient (jamais de surcompte, écart ≤ très en retard) ; la valeur exacte varie.
- **Le maximum de latence de R2 et R3 dépasse 10 s** (10,67 s et 10,21 s) ; le p95 reste sous
  la cible. Deux lots raw de plus de 5 s, avec peu de messages, coïncident avec un processeur
  saturé (trois requêtes sur 4 cœurs) ; la cause exacte n'est pas prouvée.
- Mémoire du job proche de sa limite (voir plus bas) : décision au début de la phase 6.

## Lancer le projet

Prérequis : Docker, [uv](https://docs.astral.sh/uv/), make, et un JDK 17 pour les tests Spark sur
l'hôte (`openjdk-17-jdk-headless`) ; sous Windows : WSL2 et Docker Desktop. Les ports 5434
(PostgreSQL) et 9092 (Kafka) doivent être libres. Spark : au moins 6 Go libres côté Windows.

```bash
git clone https://github.com/NdeyePendaSarr/mobile-money-fraud-streaming.git
cd mobile-money-fraud-streaming
cp .env.example .env   # puis choisis un mot de passe dans .env
make install           # environnement Python 3.12
make up                # profil streaming : Kafka, création des topics, PostgreSQL
make check             # lint, types, tests, topics et tables
make generate ARGS="--seed 42 --start 2026-11-23T00:00:00Z --duration 1d --speed max --init-profiles"
make test-integration  # run réel d'une heure simulée (écrit en base)
make stream            # job Spark : Kafka → validation → PostgreSQL
make stream-report     # bilan : envoyés = insérés + invalides ; détection (ARGS="--run N")
make topics            # liste et décrit les topics
make stats             # mémoire des conteneurs
make down              # arrêt, données conservées
make reset             # arrêt et suppression des topics, des tables et des checkpoints
```

## Mémoire mesurée

Profil `streaming` (Kafka + PostgreSQL), `docker stats`, 25/11/2026 :

| Conteneur | Repos | Charge (régime stable) | Charge (pic) |
|---|---|---|---|
| `kafka` (tas 512 Mo) | 300 MiB | ≈ 557 MiB | 597 MiB (737 MiB en `memory.peak`, cache de pages compris) |
| `postgres` | 36 MiB | 35 à 38 MiB | 38 MiB |
| **Total** | **≈ 336 MiB** | **≈ 595 MiB** | **≈ 635 MiB** |

Charge : 100 000 messages de 300 octets envoyés à **1 000 msg/s, débit imposé** au producteur de
test (`--throughput 1000`) et non capacité mesurée du broker ; 1 007,7 msg/s obtenus, latence
d'envoi p50 5 ms, p95 12 ms. Kafka tient dans son budget : pas besoin du plan B Redpanda.

Job Spark (phase 3, 26/11/2026) : **1 731 MiB au pic** (lot de 5 000 messages) sur une limite de
3 Go, ≈ 820 à 900 MiB au repos ; avec Kafka et PostgreSQL, ≈ 2,2 Go au pic pour le profil
`streaming`. Avec les règles R2 et R3 (phase 4, run de 24 min en direct) : **1 951 MiB au pic**
(`memory.peak`), ≈ 2,8 Go pour le profil `streaming`. Avec les trois requêtes de la phase 5 :
**2 955 MiB au pic, soit 96 % de la limite de 3 Go** (mémoire anonyme, essentiellement la JVM) ;
la limite sera revue au début de la phase 6.
Protocole et détail : [docs/memoire.md](docs/memoire.md).

## Licence

MIT — voir [LICENSE](LICENSE).

## Autrice

**Ndeye Penda SARR** — Master 2 Business Intelligence (UCAD) · Data Engineering (Orange Digital Center)

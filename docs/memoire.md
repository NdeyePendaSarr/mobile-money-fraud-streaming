# Mémoire mesurée (phases 1, 3, 4 et 5)

Mesure du socle (profil `streaming` : Kafka + PostgreSQL) avec `docker stats`, pour vérifier le
budget du PRD §8.4 avant d'ajouter Spark. Machine : portable Windows 11, i7-1355U, 15,6 Go de RAM,
Docker sous WSL2 plafonné à 8 Go.

## Protocole

1. Base vide : `make reset`, puis `make up` (topics recréés, tables vides).
2. **Repos** : 2 minutes après `make up`, `make stats`.
3. **Charge** : 100 000 messages de 300 octets à 1 000 messages/s sur le topic `transactions`
   (`kafka-producer-perf-test.sh`, `acks=all`), soit environ 100 s d'envoi. `docker stats` est
   relevé toutes les 5 s pendant l'envoi ; le pic du broker est lu dans `memory.peak` (cgroup v2).
4. Le producteur de test tourne dans un **conteneur à part** (`docker run --rm`, sur le réseau du
   projet) : sa JVM n'est pas comptée dans la mémoire du conteneur `kafka`.
5. Après la mesure : `make reset` (fait le 25/11/2026). Les messages de test ne sont pas du JSON : ils seraient comptés
   comme invalides par le premier consommateur (phase 3).

## Résultats (25/11/2026)

Conditions : Chrome fermé ; le PostgreSQL du projet 1 (`imf-postgres`) tournait, il n'est pas
compté.

| Conteneur | Repos (2 min après `up`) | Sous charge, régime stable | Sous charge, pic `docker stats` | `memory.peak` |
|---|---|---|---|---|
| `kafka` (tas 512 Mo) | 300 MiB | ≈ 557 MiB | 597 MiB | 737 MiB (772 841 472 o, cache de pages compris) |
| `postgres` | 36 MiB | 35 à 38 MiB | 38 MiB | — |
| **Total** | **≈ 336 MiB** | **≈ 595 MiB** | **≈ 635 MiB** | — |

Mémoire de la machine virtuelle WSL2 (`free`) :

| | `used` | `available` |
|---|---|---|
| Avant | 1,6 Gi | 5,9 Gi |
| Après la charge | 2,2 Gi | 5,3 Gi |

Producteur de test (100 000 messages × 300 octets, `--throughput 1000`, `acks=all`) :

| Débit | Latence p50 | p95 | p99 | max |
|---|---|---|---|---|
| 1 007,7 msg/s | 5 ms | 12 ms | 633 ms | 1 360 ms |

- **1 000 msg/s est un débit imposé** (`--throughput 1000`), pas une capacité mesurée : le
  producteur s'est limité à ce rythme, le broker n'a pas été poussé à saturation.
- Le p99 et le max viennent du démarrage du producteur (premières requêtes, métadonnées).
- CPU : pics de 140 à 219 % du conteneur `kafka` environ toutes les 30 s pendant la charge ; cause
  non établie (ramasse-miettes ?), à examiner seulement si Spark en souffre.

## Lecture

- Kafka tient dans son budget : tas plafonné à 512 Mo, conteneur sous 600 MiB en charge,
  737 MiB au pic cgroup en comptant le cache de pages. Le plan B Redpanda n'est pas nécessaire.
- Le socle (Kafka + PostgreSQL) occupe environ 0,6 Go en charge, sur un budget de 4 à 4,5 Go pour
  tout le profil `streaming` (PRD §8.4) : il reste de la place pour Spark (driver de 2 Go) et
  Grafana, à mesurer en phase 3.
- L'écart de `free` (+0,6 Gi de `used`) concerne toute la machine virtuelle WSL2 : il peut inclure
  la JVM du conteneur de test et d'autres processus ; il n'est pas imputable au seul socle.

## Phase 3 : job Spark Structured Streaming (26/11/2026)

Conteneur `spark-streaming` : `local[4]`, driver 2 Go, limite du conteneur 3 Go
(`mem_limit`), interface web de Spark désactivée. `docker stats` relevé toutes les 2 à 3 s.

Runs de référence, après `make reset` : A (rattrapage de 30 530 messages, 7 lots de 5 000
offsets au plus), puis B (347 messages à `--speed 60`, job allumé).

| Conteneur | Max relevé (runs A et B) |
|---|---|
| `spark-streaming` | **1 731 MiB** (lot de 5 000 messages) |
| `kafka` | 424 MiB |
| `postgres` | 67 MiB |

- Première session de mesure, même scénario : pic du job 1 683 MiB au run A (`memory.peak`
  1 735 MiB) et 1 741 MiB au run B ; les deux sessions concordent.
- **Au repos** (job allumé, topic rattrapé) : `spark-streaming` ≈ 820 à 900 MiB.
- Le job reste sous 1,75 Go, soit 58 % de sa limite de 3 Go. Avec Kafka et PostgreSQL, le profil
  `streaming` monte à ≈ 2,2 Go au pic, sous le budget de 4 à 4,5 Go (PRD §8.4), Grafana non compris.
- CPU : jusqu'à ≈ 500 à 590 % pour `spark-streaming` pendant un lot de 5 000 messages (4 cœurs
  du `local[4]` et la JVM) ; Kafka ≈ 240 à 260 % au pic.
- WSL2 (`free`) : 4,3 à 4,9 Gi disponibles pile allumée, contre 6,2 Gi pile arrêtée.

## Phase 4 : règles R2 et R3 (26/11/2026)

Run C : une journée simulée en direct (`--speed 60`, 30 533 messages en 24 min réelles, ≈ 21
msg/s), job allumé, après le run A (30 530 messages en arriéré) ; relevé `docker stats` chaque
seconde (461 relevés).

| Conteneur | Min | Max | `memory.peak` |
|---|---|---|---|
| `spark-streaming` | 1 119 MiB | **1 937 MiB** | **1 951 MiB** (65 % de la limite de 3 Go) |
| `kafka` | 336 MiB | 741 MiB | — |
| `postgres` | 83 MiB | 96 MiB | — |

- Le job monte de ≈ 1,7 Go (phase 3) à ≈ 1,95 Go : jointure avec l'instantané des 10 000 profils
  relu à chaque lot, alertes persistées, et un JVM qui a tourné plus longtemps (run A + run C).
- Kafka monte à ≈ 740 MiB : deux runs dans le topic (61 000 messages), cache de pages compris.
- Total au pic ≈ 2,8 Go pour le profil `streaming`, sous le budget de 4 à 4,5 Go (Grafana non
  compris). WSL2 (`free`) : 3,8 Gi disponibles à la fin du run C.
- **Une première tentative du run C a été invalidée** : le portable s'est mis en veille 1 h 15 en
  cours de run (trou de 4 498 s dans le relevé). Au réveil, le générateur a envoyé l'arriéré d'un
  coup et l'exécuteur Spark, qui n'avait plus de contact avec son ordonnanceur, s'est arrêté
  (60 battements de cœur perdus). Les mesures ci-dessus viennent du second run C, mené avec une
  demande « rester éveillé » à Windows pendant la durée du run, sans aucun trou dans le relevé.

## Phase 5 : trois requêtes, R1 et indicateurs par minute (28/11/2026)

Même scénario qu'en phase 4 (run A en arriéré, interrompu par un SIGKILL puis relancé, puis
run C en direct, 24 min, job allumé, veille bloquée), avec les trois requêtes `raw`, `r1` et
`kpi` dans le même conteneur (driver 2 Go, limite 3 Go). `docker stats` relevé en continu
pendant le run C (473 relevés, sans trou) ; `memory.peak` et `memory.stat` lus dans le cgroup
du conteneur à la fin du run C.

| Conteneur | Min | Max | `memory.peak` |
|---|---|---|---|
| `spark-streaming` | 1 656 MiB | 2 919 MiB | **2 955 MiB (96 % de la limite de 3 Go)** |
| `kafka` | 327 MiB | 810 MiB | — |
| `postgres` | 54 MiB | 72 MiB | — |

Décomposition du cgroup du job à la fin du run C (`memory.current` 2 929 MiB) :

| `memory.stat` | MiB | Détail |
|---|---|---|
| `anon` | **2 827** | RSS de `java` **2 708 MiB** pour un tas plafonné à 2 Go (`-Xmx2g`), soit ≈ 700 MiB hors tas ; `python3` (pilote PySpark) 135 MiB |
| `file` | 73 | cache de pages (récupérable) |
| `kernel` | 29 | dont piles 5 MiB, slab 17 MiB |

- **La mémoire monte pendant tout le run**, de ≈ 1,7 GiB au début du run C à ≈ 2,9 GiB à la fin,
  sans redescendre. Elle est presque entièrement anonyme, donc non récupérable par le noyau :
  la marge avant un arrêt pour manque de mémoire (OOM, code 137) n'est plus que de ≈ 120 MiB
  au pic (limite de 3 072 MiB).
- Par rapport à la phase 4 (1 951 MiB au pic), ≈ 1 Go de plus. Hypothèse (non vérifiée) : avec
  trois requêtes, le tas de la JVM atteint son plafond (`-Xmx2g`), ce qui n'était pas le cas en
  phase 4 ; l'état des fenêtres (quelques milliers de lignes) ne peut expliquer qu'une faible
  part de la hausse. À vérifier en phase 6 avec les journaux du GC et `jcmd GC.heap_info`.
- La part de chaque composante (état, hors tas, tas réellement occupé) n'est pas mesurée : le
  ramasse-miettes n'est pas journalisé.
- **Décision reportée au début de la phase 6** : relever `mem_limit`, réduire
  `spark.driver.memory`, ou réduire l'état, à trancher avec une mesure dédiée.

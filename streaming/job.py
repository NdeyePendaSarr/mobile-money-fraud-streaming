"""Job Spark Structured Streaming SenPay (phases 3 à 5) : Kafka → validation → PostgreSQL.

Lancé dans le conteneur ``spark-streaming`` (``make stream``) par ``spark-submit`` ;
les réglages de la session (``local[4]``, driver 2 Go, ``shuffle.partitions = 4``,
fuseau ``Africa/Dakar``, planificateur FAIR, paquets épinglés) sont passés par
``docker-compose.yml``.

Trois requêtes sur la même lecture du topic (``--sink postgres``, défaut) :

- ``raw`` : ``foreachBatch`` → ``process_batch`` (validation, transactions, R2, R3),
  inchangée depuis la phase 4 ;
- ``r1`` : transferts par client sur une fenêtre glissante, avec watermark, mode
  update → alertes R1 (upsert monotone) ;
- ``kpi`` : transactions valides par minute, région et canal, avec watermark,
  mode update → ``kpi_minute``.

Chaque requête a son checkpoint (``SENPAY_CHECKPOINT_DIR``/raw, r1, kpi) et son pool
FAIR. ``awaitAnyTermination`` : une requête arrêtée arrête tout, code de sortie ≠ 0.
Les paramètres de fenêtre et ``spark.sql.shuffle.partitions`` façonnent l'état
stocké dans les checkpoints de r1 et kpi : leur empreinte y est écrite au premier
démarrage, et un changement arrête le job (« paramètres de fenêtre modifiés : make
reset »).

``--sink console`` : affiche les messages validés (mise au point), sans checkpoint
durable et sans écrire en base.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.query import StreamingQuery

from streaming.rules import KPI_COLUMNS, R1_ALERT_COLUMNS, kpi_windows, r1_alerts, r1_windows
from streaming.rules_config import RulesConfig, RulesConfigError, load_rules_config
from streaming.sinks import PgSettings, process_agg_batch, process_batch
from streaming.validation import validate

TOPIC = "transactions"
TRIGGER = "5 seconds"  # déclencheur (I7)
MAX_OFFSETS_PER_TRIGGER = 5_000  # borne la taille d'un micro-batch (I7)
EXPECTED_TIMEZONE = "Africa/Dakar"  # F9 : jamais le fuseau de la machine
QUERY_NAMES: tuple[str, ...] = ("raw", "r1", "kpi")
FINGERPRINT_FILE = "senpay_parametres.json"


class FingerprintError(RuntimeError):
    """Les paramètres qui façonnent l'état ont changé depuis la création du checkpoint."""


def state_parameters(rules: RulesConfig, shuffle_partitions: str) -> dict[str, dict[str, object]]:
    """Paramètres qui façonnent l'état de r1 et de kpi : fenêtres, watermark, partitions.

    Le seuil de R1 n'en fait pas partie : il filtre la sortie (``r1_alerts``) sans
    toucher à l'état des fenêtres ; le changer ne demande pas de ``make reset``.
    """
    commun: dict[str, object] = {
        "watermark": rules.streaming.watermark.text,
        "spark.sql.shuffle.partitions": shuffle_partitions,
    }
    return {
        "r1": {"window": rules.r1.window.text, "slide": rules.r1.slide.text, **commun},
        "kpi": {"window": rules.kpi.window.text, **commun},
    }


def check_fingerprint(directory: Path, parameters: Mapping[str, object]) -> str:
    """Écrit l'empreinte au premier démarrage ; arrête si elle a changé depuis.

    Le fichier vit à côté des dossiers de Spark (offsets/, commits/, state/), qui
    l'ignore ; ``make reset`` le supprime avec le checkpoint.
    """
    contenu = json.dumps(parameters, sort_keys=True, ensure_ascii=False)
    empreinte = hashlib.sha256(contenu.encode("utf-8")).hexdigest()
    fichier = directory / FINGERPRINT_FILE
    if fichier.exists():
        enregistree = json.loads(fichier.read_text(encoding="utf-8"))
        if enregistree.get("empreinte") != empreinte:
            raise FingerprintError(
                f"paramètres de fenêtre modifiés : make reset ({directory.name} : "
                f"{enregistree.get('parametres')} → {dict(parameters)})"
            )
        return empreinte
    directory.mkdir(parents=True, exist_ok=True)
    fichier.write_text(
        json.dumps({"empreinte": empreinte, "parametres": parameters}, ensure_ascii=False),
        encoding="utf-8",
    )
    return empreinte


def aggregate_streams(valid: DataFrame, rules: RulesConfig) -> tuple[DataFrame, DataFrame]:
    """Alertes R1 et indicateurs par minute d'un flux de transactions valides.

    Un seul watermark sur ``event_time`` pour les deux agrégations (F11).

    Comportement observé (et non supposé) : le watermark qui sert à écarter les
    événements en retard d'un lot vient des lots **déjà terminés**, pas du lot en
    cours. La tolérance réelle peut donc dépasser le watermark configuré d'un ou deux
    déclenchements ; un événement est soit compté, soit écarté, **jamais compté deux
    fois** (pas de surcompte).

    Preuve (test d'intégration de la phase 5, 27/11/2026), dans
    ``kpi/commits/<N>`` (champ ``nextBatchWatermarkMs``, écrit à la fin du lot N) :

    - lot 298 : contient l'événement de 02:50 ; commit 297 = 2026-11-24T23:49:58Z,
      commit 298 = 2026-11-26T02:40:00Z ;
    - lot 299 : contient un CASH_OUT de 02:30 (20 min de retard), envoyé 0,3 s après
      l'écriture de la fenêtre de 02:50 : il a été **compté** dans ``kpi_minute``,
      bien que commit 298 annonce déjà un watermark de 02:40 ;
    - le même retardataire, envoyé un lot plus tard, est écarté (test rejoué).
    """
    marque = valid.withWatermark("event_time", rules.streaming.watermark.text)
    alertes = r1_alerts(r1_windows(marque, rules.r1), rules.r1)
    kpi = kpi_windows(marque, rules.kpi)
    return alertes.select(*R1_ALERT_COLUMNS), kpi.select(*KPI_COLUMNS)


def read_transactions(spark: SparkSession, bootstrap: str) -> DataFrame:
    """Flux brut du topic : texte du message et métadonnées Kafka conservées (F10)."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")  # I6 : un checkpoint vide relit tout
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .load()
        .select(
            F.col("value").cast("string").alias("value"),
            # Horodatage Kafka (CreateTime, temps réel) : base de la latence (F10)
            F.col("timestamp").alias("ingested_at"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
    )


def _log_batch(settings: PgSettings, rules: RulesConfig) -> Callable[[DataFrame, int], None]:
    """Fonction ``foreachBatch`` : traite le lot et écrit une ligne de bilan sur stdout."""

    def handle(batch: DataFrame, batch_id: int) -> None:
        summary = process_batch(batch, batch_id, settings, rules)
        print(
            f"lot {summary.batch_id} : {summary.nb_lus} lus, {summary.nb_valides} valides, "
            f"{summary.nb_inseres} insérés, {summary.nb_invalides} invalides "
            f"{summary.nb_invalid_by_reason}, alertes {summary.nb_alerts_by_rule} "
            f"({summary.nb_alertes_inserees} insérées)"
            + (" (rejeu : lot déjà fusionné, bilan d'origine conservé)" if summary.replay else ""),
            flush=True,
        )

    return handle


def _log_agg_batch(query_name: str, settings: PgSettings) -> Callable[[DataFrame, int], None]:
    """Fonction ``foreachBatch`` de r1 ou kpi : upsert idempotent et ligne de bilan."""

    def handle(batch: DataFrame, batch_id: int) -> None:
        summary = process_agg_batch(batch, batch_id, query_name, settings)
        if summary.replay:
            print(
                f"{query_name} lot {batch_id} : rejeu, bilan déjà présent, {summary.nb_rows} "
                "fenêtres recalculées (état validé), rien d'écrit",
                flush=True,
            )
        elif summary.nb_rows:
            print(
                f"{query_name} lot {batch_id} : {summary.nb_rows} fenêtres émises, "
                f"{summary.nb_ecrites} écrites",
                flush=True,
            )

    return handle


def start_query(
    spark: SparkSession,
    df: DataFrame,
    name: str,
    handler: Callable[[DataFrame, int], None],
    checkpoint_root: Path,
    output_mode: str,
) -> StreamingQuery:
    """Démarre une requête ``foreachBatch`` dans son propre pool FAIR.

    La requête garde la propriété locale du fil qui la démarre : le pool est fixé
    juste avant ``start()`` (la requête suivante le remplace par le sien).
    """
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", name)
    query = (
        df.writeStream.foreachBatch(handler)
        .outputMode(output_mode)
        .option("checkpointLocation", str(checkpoint_root / name))
        .trigger(processingTime=TRIGGER)
        .queryName(name)
        .start()
    )
    return query


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(prog="streaming.job", description=__doc__.split("\n\n")[0])
    parser.add_argument("--sink", choices=("postgres", "console"), default="postgres")
    args = parser.parse_args(argv)

    # Seuils des règles lus avant Spark : une configuration invalide arrête le job (J1)
    rules_path = Path(os.environ.get("SENPAY_RULES_CONFIG", "config/rules.toml"))
    try:
        rules = load_rules_config(rules_path)
    except RulesConfigError as erreur:
        print(f"ÉCHEC : configuration des règles : {erreur}", flush=True)
        return 1

    bootstrap = os.environ.get("SENPAY_KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    spark = SparkSession.builder.appName("senpay-streaming").getOrCreate()
    timezone = spark.conf.get("spark.sql.session.timeZone")
    if timezone != EXPECTED_TIMEZONE:
        print(f"ÉCHEC : spark.sql.session.timeZone = {timezone}, {EXPECTED_TIMEZONE} attendu")
        return 1

    stream = read_transactions(spark, bootstrap)
    if args.sink == "console":
        query = (
            validate(stream)
            .select("kafka_partition", "kafka_offset", "invalid_reason", "transaction_id", "type")
            .writeStream.format("console")
            .option("truncate", "false")
            .option("numRows", 10)
            .trigger(processingTime=TRIGGER)
            .start()
        )
        query.awaitTermination()
        return 0

    settings = PgSettings.from_env()
    racine = Path(os.environ.get("SENPAY_CHECKPOINT_DIR", "/opt/spark-checkpoints"))
    partitions = spark.conf.get("spark.sql.shuffle.partitions") or ""
    try:
        for name, parametres in state_parameters(rules, partitions).items():
            empreinte = check_fingerprint(racine / name, parametres)
            print(
                f"{name} : paramètres d'état {parametres} (empreinte {empreinte[:12]})", flush=True
            )
    except FingerprintError as erreur:
        print(f"ÉCHEC : {erreur}", flush=True)
        return 1

    mode = spark.sparkContext.getConf().get("spark.scheduler.mode", "FIFO")
    print(f"planificateur : {mode}, un pool par requête : {', '.join(QUERY_NAMES)}", flush=True)

    # Une seule définition de lecture ; chaque requête l'exécute avec son propre plan
    valid = validate(stream).where(F.col("invalid_reason").isNull())
    alertes_r1, kpi = aggregate_streams(valid, rules)
    queries = [
        start_query(spark, stream, "raw", _log_batch(settings, rules), racine, "append"),
        start_query(spark, alertes_r1, "r1", _log_agg_batch("r1", settings), racine, "update"),
        start_query(spark, kpi, "kpi", _log_agg_batch("kpi", settings), racine, "update"),
    ]
    try:
        spark.streams.awaitAnyTermination()
        arretees = [q.name for q in queries if not q.isActive]
        print(f"ÉCHEC : requête(s) arrêtée(s) : {', '.join(arretees)} ; arrêt du job", flush=True)
    except Exception as erreur:  # une requête en échec lève ici
        print(f"ÉCHEC : une requête a échoué : {erreur}", flush=True)
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

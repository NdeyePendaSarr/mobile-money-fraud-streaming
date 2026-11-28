"""Phase 5 : R1 (rafale) et kpi_minute.

(a) DataFrame statique : cas de bornes R1-1 à R1-8 et R1-12 (phase 0 §6), bornes de
    minute du KPI, CASH_IN compté ;
(b) streaming local sans Kafka (source fichiers JSON, ``processAllAvailable``) :
    R1-9 (6e transfert 3 min en retard, compté), R1-10 (6 → 9, fenêtre réémise),
    KPI avec un retard dans le watermark (compté) et un au-delà (absent) ;
et l'empreinte des paramètres d'état (arrêt si elle change).

Heures en UTC (= heure de Dakar) ; fenêtres de R1 alignées sur les multiples de 30 s.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, Row, SparkSession

from streaming.job import FingerprintError, aggregate_streams, check_fingerprint, state_parameters
from streaming.rules import kpi_windows, r1_alerts, r1_windows
from streaming.rules_config import Duration, load_rules_config

CFG = load_rules_config(Path("config/rules.toml"))
T0 = datetime(2026, 11, 23, 12, 0, 0, tzinfo=UTC)  # début de fenêtre aligné
SCHEMA = (
    "event_time timestamp, sender_id string, type string, amount_xof long, "
    "region string, channel string, ingested_at timestamp"
)


def tx(sender: str, secondes: float, type_: str = "TRANSFER", region: str = "Dakar") -> Row:
    """Une transaction valide à T0 + secondes."""
    instant = T0 + timedelta(seconds=secondes)
    canal = "AGENT" if type_ in ("CASH_IN", "CASH_OUT") else "APP"
    return Row(
        event_time=instant,
        sender_id=sender,
        type=type_,
        amount_xof=1_000,
        region=region,
        channel=canal,
        ingested_at=instant,
    )


def frame(spark: SparkSession, rows: list[Row]) -> DataFrame:
    return spark.createDataFrame(rows, SCHEMA)


# --- (a) R1-1 à R1-8 (phase 0 §6), DataFrame statique -----------------------------

CAS_R1: list[tuple[str, list[tuple[str, int, str]], bool]] = [
    ("R1-1 5 transferts en 60 s", [("TRANSFER", s, "A") for s in (0, 12, 24, 36, 48)], False),
    ("R1-2 6 transferts en 60 s", [("TRANSFER", s, "A") for s in (0, 10, 20, 30, 40, 50)], True),
    (
        "R1-3 6 sur 90 s, premier à 0:29",
        [("TRANSFER", s, "A") for s in (29, 47, 65, 83, 101, 119)],
        True,
    ),
    (
        "R1-4 5 TRANSFER + 1 PAYMENT",
        [("TRANSFER", s, "A") for s in (0, 10, 20, 30, 40)] + [("PAYMENT", 50, "A")],
        False,
    ),
    (
        "R1-5 3 du client A + 3 du client B",
        [("TRANSFER", s, "A") for s in (0, 10, 20)] + [("TRANSFER", s, "B") for s in (30, 40, 50)],
        False,
    ),
    (
        "R1-6 0, 10, 20, 30, 40 s puis 120 s (fin exclue)",
        [("TRANSFER", s, "A") for s in (0, 10, 20, 30, 40, 120)],
        False,
    ),
    (
        "R1-7 6 en 110 s, premier à 0:05",
        [("TRANSFER", s, "A") for s in (5, 27, 49, 71, 93, 115)],
        True,
    ),
    (
        "R1-8 6 en 110 s, premier à 0:15",
        [("TRANSFER", s, "A") for s in (15, 37, 59, 81, 103, 125)],
        False,
    ),
]


def _client(cas: int, lettre: str) -> str:
    return f"U-0{cas:02d}00{'1' if lettre == 'A' else '2'}"


@pytest.fixture(scope="module")
def alertes_r1(spark: SparkSession) -> list[Row]:
    rows = [
        tx(_client(i, lettre), s, type_)
        for i, (_, evenements, _) in enumerate(CAS_R1)
        for type_, s, lettre in evenements
    ]
    return r1_alerts(r1_windows(frame(spark, rows), CFG.r1), CFG.r1).collect()


@pytest.mark.parametrize("index", range(len(CAS_R1)), ids=[c[0] for c in CAS_R1])
def test_r1_bornes(alertes_r1: list[Row], index: int) -> None:
    clients = {_client(index, "A"), _client(index, "B")}
    obtenue = any(a["sender_id"] in clients for a in alertes_r1)
    assert obtenue == CAS_R1[index][2]


def test_r1_12_alert_id_et_details(alertes_r1: list[Row]) -> None:
    # R1-12 : alert_id = sha256 d'une chaîne connue ; fenêtre [12:00:00 ; 12:02:00[ de R1-2
    client = _client(1, "A")
    attendu = hashlib.sha256(f"R1|{client}|2026-11-23T12:00:00.000Z".encode()).hexdigest()
    (alerte,) = [a for a in alertes_r1 if a["alert_id"] == attendu]
    assert alerte["sender_id"] == client and alerte["severity"] == "MOYENNE"
    # Spark rend un datetime naïf dans le fuseau de session (Dakar = UTC)
    assert alerte["window_start"] == T0.replace(tzinfo=None)
    assert alerte["window_end"] == (T0 + timedelta(minutes=2)).replace(tzinfo=None)
    details = json.loads(alerte["details"])
    # Compteur numérique (alerts_r1_compteur) et seuils appliqués
    assert details == {
        "nb_transferts": 6,
        "montant_total_xof": 6_000,
        "seuil": 5,
        "fenetre": "2 minutes",
        "pas": "30 seconds",
    }
    assert isinstance(details["nb_transferts"], int)


# --- (a) KPI : bornes de minute, CASH_IN compté ---------------------------------------


def test_kpi_bornes_de_minute_et_cash_in(spark: SparkSession) -> None:
    rows = [
        tx("U-000001", 59.999),  # 12:00:59.999 → fenêtre de 12:00
        tx("U-000002", 60.0),  # 12:01:00.000 → fenêtre de 12:01
        tx("U-000003", 10, "CASH_IN", "Kaolack"),  # entrant : compté aussi
    ]
    resultat = {
        (r["window_start"], r["region"], r["channel"]): (
            r["nb_transactions"],
            r["montant_total_xof"],
        )
        for r in kpi_windows(frame(spark, rows), CFG.kpi).collect()
    }
    debut, suivante = T0.replace(tzinfo=None), (T0 + timedelta(minutes=1)).replace(tzinfo=None)
    assert resultat == {
        (debut, "Dakar", "APP"): (1, 1_000),
        (suivante, "Dakar", "APP"): (1, 1_000),
        (debut, "Kaolack", "AGENT"): (1, 1_000),
    }


# --- (b) Streaming local, source fichiers JSON ----------------------------------------


class Flux:
    """Requête de streaming locale : on dépose des fichiers JSON, on lit les lots émis."""

    def __init__(self, spark: SparkSession, tmp: Path, sortie: str) -> None:
        self.source = tmp / "source"
        self.source.mkdir()
        self.lots: list[list[dict[str, Any]]] = []
        stream = (
            spark.readStream.schema(SCHEMA)
            .option("maxFilesPerTrigger", 1)  # un fichier = un lot : le watermark avance entre deux
            .json(str(self.source))
        )
        alertes, kpi = aggregate_streams(stream, CFG)
        df = alertes if sortie == "r1" else kpi

        def collecter(batch: DataFrame, _batch_id: int) -> None:
            self.lots.append([r.asDict() for r in batch.collect()])

        self.query = (
            df.writeStream.foreachBatch(collecter)
            .outputMode("update")
            .option("checkpointLocation", str(tmp / "checkpoint"))
            .start()
        )
        self.n = 0

    def deposer(self, rows: list[Row]) -> list[dict[str, Any]]:
        """Dépose un fichier, traite tout, renvoie les lignes émises par ce dépôt."""
        avant = len(self.lots)
        lignes = [
            json.dumps(
                {
                    **r.asDict(),
                    "event_time": r["event_time"].isoformat(),
                    "ingested_at": r["ingested_at"].isoformat(),
                }
            )
            for r in rows
        ]
        (self.source / f"{self.n:04d}.json").write_text("\n".join(lignes) + "\n")
        self.n += 1
        self.query.processAllAvailable()
        return [ligne for lot in self.lots[avant:] for ligne in lot]

    def arreter(self) -> None:
        self.query.stop()


def _nb(alerte: dict[str, Any]) -> int:
    return int(json.loads(alerte["details"])["nb_transferts"])


def test_r1_9_sixieme_transfert_en_retard_compte(spark: SparkSession, tmp_path: Path) -> None:
    flux = Flux(spark, tmp_path, "r1")
    try:
        client = "U-090001"
        # 5 transferts à 12:00:00–12:00:40, puis un autre client à 12:03:50 :
        # le watermark passe à 11:53:50
        premier = flux.deposer([tx(client, s) for s in (0, 10, 20, 30, 40)] + [tx("U-090002", 230)])
        assert premier == []  # 5 transferts : pas d'alerte
        # Le 6e transfert (12:00:50) arrive 3 min en retard, dans le watermark (10 min)
        second = flux.deposer([tx(client, 50)])
        assert second and all(a["sender_id"] == client for a in second)
        assert {_nb(a) for a in second} == {6}
    finally:
        flux.arreter()


def test_r1_10_rafale_qui_grossit(spark: SparkSession, tmp_path: Path) -> None:
    flux = Flux(spark, tmp_path, "r1")
    try:
        client = "U-100001"
        premier = flux.deposer([tx(client, s) for s in (0, 10, 20, 30, 40, 50)])
        fenetre = hashlib.sha256(f"R1|{client}|2026-11-23T12:00:00.000Z".encode()).hexdigest()
        assert {_nb(a) for a in premier if a["alert_id"] == fenetre} == {6}
        # 3 transferts de plus dans la même fenêtre : elle est réémise avec 9 (mode update)
        second = flux.deposer([tx(client, s) for s in (55, 60, 65)])
        assert {_nb(a) for a in second if a["alert_id"] == fenetre} == {9}
    finally:
        flux.arreter()


def test_kpi_retard_dans_et_hors_watermark(spark: SparkSession, tmp_path: Path) -> None:
    flux = Flux(spark, tmp_path, "kpi")
    try:
        # 12:00:10 et 12:30:00 : le watermark passe à 12:20:00
        flux.deposer([tx("U-110001", 10), tx("U-110002", 30 * 60)])
        # 12:15 : au-delà du watermark → jeté ; 12:25 : dans le watermark → compté
        second = flux.deposer([tx("U-110003", 15 * 60), tx("U-110004", 25 * 60)])
        fenetres = {r["window_start"] for r in second}
        assert (T0 + timedelta(minutes=25)).replace(tzinfo=None) in fenetres
        assert (T0 + timedelta(minutes=15)).replace(tzinfo=None) not in fenetres
        tous = {r["window_start"] for lot in flux.lots for r in lot}
        assert (T0 + timedelta(minutes=15)).replace(tzinfo=None) not in tous
    finally:
        flux.arreter()


# --- Empreinte des paramètres d'état ---------------------------------------------------


def test_empreinte_ecrite_puis_controlee(tmp_path: Path) -> None:
    parametres = state_parameters(CFG, "4")
    premiere = check_fingerprint(tmp_path / "r1", parametres["r1"])
    assert check_fingerprint(tmp_path / "r1", parametres["r1"]) == premiere  # inchangée
    # Fenêtre modifiée : arrêt avec le message attendu
    autre = state_parameters(
        replace(CFG, r1=replace(CFG.r1, window=Duration("3 minutes", 180))), "4"
    )
    with pytest.raises(FingerprintError, match="paramètres de fenêtre modifiés : make reset"):
        check_fingerprint(tmp_path / "r1", autre["r1"])
    # Watermark modifié : arrêt aussi (r1 et kpi)
    marque = replace(CFG, streaming=replace(CFG.streaming, watermark=Duration("5 minutes", 300)))
    with pytest.raises(FingerprintError):
        check_fingerprint(tmp_path / "r1", state_parameters(marque, "4")["r1"])
    # shuffle.partitions fait partie de l'empreinte
    with pytest.raises(FingerprintError):
        check_fingerprint(tmp_path / "r1", state_parameters(CFG, "8")["r1"])


def test_seuil_hors_empreinte(tmp_path: Path) -> None:
    # Le seuil filtre la sortie sans toucher à l'état : le changer ne bloque pas le job
    check_fingerprint(tmp_path / "r1", state_parameters(CFG, "4")["r1"])
    seuil_7 = state_parameters(replace(CFG, r1=replace(CFG.r1, threshold=7)), "4")
    check_fingerprint(tmp_path / "r1", seuil_7["r1"])
    assert "threshold" not in seuil_7["r1"]

"""Tests d'intégration de la phase 4 (``make test-integration``, services démarrés).

- ``test_rejeu_de_la_fusion_sans_doublon`` : la transaction de fusion (transactions,
  alertes, transits, bilan) rejouée deux fois sur la vraie base n'écrit qu'une fois ;
  le tout tourne dans une transaction annulée à la fin : la base n'est pas modifiée.
- ``test_j12_profil_modifie_vu_au_lot_suivant`` (J12, R2-10 de la phase 0) : **exige
  le job allumé** (``make stream``). Témoin positif (médiane 10 000 → alerte R2), puis
  médiane passée à 100 000 en base → même montant, plus d'alerte. Ses messages ne
  sont pas dans ``generator_runs`` : il passe en dernier, puis ``make reset``.
"""

from __future__ import annotations

import os
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from confluent_kafka import Producer

from producer.events import Transaction
from scripts.stream_report import KpiCheck, check_kpi
from streaming.sinks import BatchSummary, merge_agg_batch, merge_batch

pytestmark = pytest.mark.integration

TOPIC = "transactions"
# Client réservé, hors de la population du générateur (U-000001 à U-010000)
CLIENT_J12 = "U-999999"
# Au plus deux déclenchements de 5 s, plus la durée d'un lot
DELAI_MAX_S = 15.0


def _connect() -> psycopg.Connection[tuple[Any, ...]]:
    return psycopg.connect(
        host=os.environ["SENPAY_PG_HOST"],
        port=int(os.environ["SENPAY_PG_PORT"]),
        user=os.environ["SENPAY_PG_USER"],
        password=os.environ["SENPAY_PG_PASSWORD"],
        dbname=os.environ["SENPAY_PG_DB"],
    )


# --- Rejeu de la fusion --------------------------------------------------------


def test_rejeu_de_la_fusion_sans_doublon() -> None:
    lot = 10**12  # numéro de lot hors de portée du job
    tx_id = str(uuid.uuid4())
    alert_id = "a" * 64
    maintenant = datetime.now(UTC)
    with _connect() as db, db.transaction(force_rollback=True):
        db.execute(
            "insert into transactions_staging (batch_id, transaction_id, schema_version, "
            "event_time, sender_id, receiver_id, type, amount_xof, region, channel, agent_id, "
            "ingested_at, kafka_partition, kafka_offset) values "
            "(%s, %s, 1, %s, 'U-999998', 'U-000001', 'TRANSFER', 600000, 'Dakar', 'APP', null, "
            "%s, 0, %s)",
            (lot, tx_id, maintenant, maintenant, 10**12),
        )
        db.execute(
            "insert into alerts_staging (batch_id, alert_id, rule_id, transaction_id, sender_id, "
            "severity, event_time, ingested_at, details) values "
            "(%s, %s, 'R3', %s, 'U-999998', 'MOYENNE', %s, %s, '{\"montant_xof\": 600000}')",
            (lot, alert_id, tx_id, maintenant, maintenant),
        )
        bilan = BatchSummary(lot, 1, 1, 0, {}, {"R3": 1})

        premier = merge_batch(db, lot, bilan, maintenant)
        detected_at = db.execute(
            "select detected_at from alerts where alert_id = %s", (alert_id,)
        ).fetchone()
        ligne_bilan = db.execute(
            "select nb_inseres, nb_alerts_by_rule, processed_at from stream_batches "
            "where batch_id = %s",
            (lot,),
        ).fetchone()
        # Le rejeu reçoit de nouveau les mêmes lignes en transit (même lot, mêmes offsets)
        db.execute(
            "insert into alerts_staging (batch_id, alert_id, rule_id, transaction_id, sender_id, "
            "severity, event_time, ingested_at, details) values "
            "(%s, %s, 'R3', %s, 'U-999998', 'MOYENNE', %s, %s, '{\"montant_xof\": 600000}')",
            (lot, alert_id, tx_id, maintenant, maintenant),
        )
        second = merge_batch(db, lot, bilan, maintenant)

        assert (premier.nb_inseres, premier.nb_alertes_inserees, premier.bilan_ecrit) == (
            1,
            1,
            True,
        )
        assert (second.nb_inseres, second.nb_alertes_inserees, second.bilan_ecrit) == (0, 0, False)
        nb = db.execute("select count(*) from alerts where alert_id = %s", (alert_id,)).fetchone()
        assert nb is not None and nb[0] == 1
        apres = db.execute(
            "select detected_at from alerts where alert_id = %s", (alert_id,)
        ).fetchone()
        assert apres == detected_at  # detected_at inchangé
        bilan_apres = db.execute(
            "select nb_inseres, nb_alerts_by_rule, processed_at from stream_batches "
            "where batch_id = %s",
            (lot,),
        ).fetchone()
        assert bilan_apres == ligne_bilan  # bilan d'origine intact
        reste = db.execute(
            "select (select count(*) from transactions_staging where batch_id = %s) + "
            "(select count(*) from alerts_staging where batch_id = %s)",
            (lot, lot),
        ).fetchone()
        assert reste is not None and reste[0] == 0


# --- Phase 5 (c) : upserts R1 et KPI, contrôle KPI, sur la vraie base ------------
# Tout tourne dans une transaction annulée à la fin : la base n'est pas modifiée.

LOT = 10**12  # numéros de lot hors de portée du job


def _stage_r1(db: psycopg.Connection[tuple[Any, ...]], lot: int, alert_id: str, nb: int) -> None:
    debut = datetime(2030, 1, 1, 12, 0, tzinfo=UTC)
    db.execute(
        "insert into alerts_r1_staging (batch_id, alert_id, sender_id, severity, window_start, "
        "window_end, ingested_at, details) values (%s, %s, 'U-999990', 'MOYENNE', %s, %s, %s, %s)",
        (lot, alert_id, debut, debut + timedelta(minutes=2), debut, f'{{"nb_transferts": {nb}}}'),
    )


def _r1(db: psycopg.Connection[tuple[Any, ...]], alert_id: str) -> tuple[Any, ...]:
    row = db.execute(
        "select (details->>'nb_transferts')::int, detected_at, last_updated_at, ingested_at "
        "from alerts where alert_id = %s",
        (alert_id,),
    ).fetchone()
    assert row is not None
    return row


def test_r1_11_upsert_monotone() -> None:
    alert_id = "b" * 64
    with _connect() as db, db.transaction(force_rollback=True):
        _stage_r1(db, LOT, alert_id, 9)
        merge_agg_batch(db, "r1", LOT, 1, datetime.now(UTC))
        nb, detected_at, last_updated_at, ingested_at = _r1(db, alert_id)
        assert (nb, last_updated_at) == (9, None)  # insertion : last_updated_at NULL
        # R1-11 : rejeu d'un lot ancien où la fenêtre comptait 7 → reste 9
        _stage_r1(db, LOT + 1, alert_id, 7)
        merge_agg_batch(db, "r1", LOT + 1, 1, datetime.now(UTC))
        assert _r1(db, alert_id)[:3] == (9, detected_at, None)
        # La rafale grossit à 10 → mise à jour, detected_at inchangé, trigger silencieux
        _stage_r1(db, LOT + 2, alert_id, 10)
        merge_agg_batch(db, "r1", LOT + 2, 1, datetime.now(UTC))
        nb, detected_apres, last_apres, ingested_apres = _r1(db, alert_id)
        assert (nb, detected_apres, ingested_apres) == (10, detected_at, ingested_at)
        assert last_apres is not None and last_apres >= detected_at
        # Bilans écrits, transit vide
        nb_bilans = db.execute(
            "select count(*) from agg_batches where query_name = 'r1' and batch_id >= %s", (LOT,)
        ).fetchone()
        assert nb_bilans is not None and nb_bilans[0] == 3
        reste = db.execute(
            "select count(*) from alerts_r1_staging where batch_id >= %s", (LOT,)
        ).fetchone()
        assert reste is not None and reste[0] == 0


def test_garde_kpi_ne_redescend_pas() -> None:
    fenetre = datetime(2030, 1, 1, 12, 0, tzinfo=UTC)

    def stage(lot: int, nb: int) -> None:
        db.execute(
            "insert into kpi_minute_staging (batch_id, window_start, region, channel, "
            "nb_transactions, montant_total_xof) values (%s, %s, 'Dakar', 'APP', %s, %s)",
            (lot, fenetre, nb, nb * 1_000),
        )

    def lire() -> tuple[Any, ...]:
        row = db.execute(
            "select nb_transactions, montant_total_xof, updated_at from kpi_minute "
            "where window_start = %s and region = 'Dakar' and channel = 'APP'",
            (fenetre,),
        ).fetchone()
        assert row is not None
        return row

    with _connect() as db, db.transaction(force_rollback=True):
        stage(LOT, 5)
        merge_agg_batch(db, "kpi", LOT, 1, datetime.now(UTC))
        nb, montant, premier = lire()
        assert (nb, montant) == (5, 5_000)
        stage(LOT + 1, 3)  # rejeu plus ancien : sans effet
        merge_agg_batch(db, "kpi", LOT + 1, 1, datetime.now(UTC))
        assert lire() == (5, 5_000, premier)
        stage(LOT + 2, 7)  # retard dans le watermark : la fenêtre grossit
        merge_agg_batch(db, "kpi", LOT + 2, 1, datetime.now(UTC))
        nb, montant, apres = lire()
        assert (nb, montant) == (7, 7_000) and apres >= premier


def _controle_kpi_cas(kpi: dict[tuple[int, str], int]) -> KpiCheck:
    """Run fictif (2030) : 3 transactions à 12:00, 2 à 12:01, 2 très en retard ; kpi donné."""
    debut = datetime(2030, 1, 1, 12, 0, tzinfo=UTC)
    with _connect() as db, db.transaction(force_rollback=True):
        row = db.execute(
            "insert into generator_runs (seed, sim_start, sim_end, speed, params, nb_very_late, "
            "ended_at) values (999999, %s, %s, null, '{}', 2, now()) returning run_id",
            (debut, debut + timedelta(minutes=10)),
        ).fetchone()
        assert row is not None
        run_id = int(row[0])
        for i, minute in enumerate((0, 0, 0, 1, 1)):
            db.execute(
                "insert into transactions (transaction_id, schema_version, event_time, sender_id, "
                "receiver_id, type, amount_xof, region, channel, agent_id, ingested_at, "
                "kafka_partition, kafka_offset) values (%s, 1, %s, 'U-999990', 'U-000001', "
                "'TRANSFER', 1000, 'Dakar', 'APP', null, now(), 0, %s)",
                (str(uuid.uuid4()), debut + timedelta(minutes=minute, seconds=i), 10**12 + i),
            )
        for (minute, region), nb in kpi.items():
            db.execute(
                "insert into kpi_minute (window_start, region, channel, nb_transactions, "
                "montant_total_xof, updated_at) values (%s, %s, 'APP', %s, %s, now())",
                (debut + timedelta(minutes=minute), region, nb, nb * 1_000),
            )
        resultat = check_kpi(db, run_id)
    assert resultat is not None
    return resultat


@pytest.mark.parametrize(
    ("nom", "kpi", "ok", "ecart", "surcomptees"),
    [
        ("égalité", {(0, "Dakar"): 3, (1, "Dakar"): 2}, True, 0, 0),
        ("1 très en retard jeté", {(0, "Dakar"): 2, (1, "Dakar"): 2}, True, 1, 0),
        ("fenêtre entière jetée", {(0, "Dakar"): 3}, True, 2, 0),
        ("surcompte", {(0, "Dakar"): 4, (1, "Dakar"): 2}, False, -1, 1),
    ],
)
def test_controle_kpi(
    nom: str, kpi: dict[tuple[int, str], int], ok: bool, ecart: int, surcomptees: int
) -> None:
    resultat = _controle_kpi_cas(kpi)
    assert resultat.ok is ok, nom
    assert (resultat.ecart_nb, resultat.nb_fenetres_surcomptees) == (ecart, surcomptees)
    assert resultat.nb_very_late == 2 and resultat.nb_verite_total == 5


# --- Phase 5 (d) : Kafka + job, datée de la veille réelle ------------------------
# EXIGE le job allumé (make stream). À lancer avant J12 et les tests qui envoient des
# événements datés d'aujourd'hui (ils feraient avancer le watermark), puis make reset.

DELAI_AGREGAT_S = 30.0  # deux déclenchements, plus les lots des trois requêtes


def _envoyer_tx(producteur: Producer, tx: Transaction) -> str:
    producteur.produce(TOPIC, key=tx.sender_id.encode(), value=tx.to_json().encode())
    assert producteur.flush(10) == 0
    return str(tx.transaction_id)


def _transfert(client: str, instant: datetime, receveur: int, montant: int = 1_000) -> Transaction:
    return Transaction(
        transaction_id=uuid.uuid4(),
        event_time=instant,
        sender_id=client,
        receiver_id=f"U-{receveur:06d}",
        type="TRANSFER",
        amount_xof=montant,
        region="Dakar",
        channel="APP",
        agent_id=None,
    )


def _attendre(
    requete: str, params: tuple[Any, ...], quoi: str, delai: float = DELAI_AGREGAT_S
) -> None:
    """Attend qu'une requête SQL renvoie une ligne ; échec explicite sinon."""
    debut = time.monotonic()
    while time.monotonic() - debut < delai:
        with _connect() as db:
            if db.execute(requete, params).fetchone() is not None:
                return
        time.sleep(0.5)
    pytest.fail(f"{quoi} absent après {delai} s : job arrêté ? (make stream)")


def _attendre_lot(requete: str, apres: datetime) -> None:
    """Attend un lot de la requête r1 ou kpi démarré après ``apres``."""
    _attendre(
        "select 1 from agg_batches where query_name = %s and started_at > %s",
        (requete, apres),
        f"lot {requete} postérieur à {apres}",
    )


def test_phase5_rafale_en_retard_et_nuit_hors_watermark() -> None:
    veille = (datetime.now(UTC) - timedelta(days=1)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    producteur = Producer(
        {"bootstrap.servers": os.environ["SENPAY_KAFKA_BOOTSTRAP_SERVERS"], "acks": "all"}
    )

    # Nuit : un événement à 02:50 fait passer le watermark de kpi à 02:40…
    temoin = _transfert("U-999991", veille + timedelta(hours=2, minutes=50), 1)
    _envoyer_tx(producteur, temoin)
    _attendre(
        "select 1 from kpi_minute where window_start = %s and region = 'Dakar' and channel = 'APP'",
        (veille + timedelta(hours=2, minutes=50),),
        "fenêtre KPI de 02:50",
    )
    # Spark (≥ 3.4) écarte les retardataires d'après le watermark du lot PRÉCÉDENT : le
    # watermark de 02:40, calculé à la fin du lot de 02:50, ne sert qu'à partir du lot
    # d'après le suivant. On attend donc un lot kpi de plus avant d'envoyer le retardataire.
    _attendre_lot("kpi", datetime.now(UTC))
    # … puis un CASH_OUT de 600 000 à 02:30 : 20 min de retard, au-delà du watermark
    envoi = datetime.now(UTC)
    cash_out = Transaction(
        transaction_id=uuid.uuid4(),
        event_time=veille + timedelta(hours=2, minutes=30),
        sender_id="U-999992",  # sans profil : R2 ne peut pas s'appliquer
        receiver_id=None,
        type="CASH_OUT",
        amount_xof=600_000,
        region="Ziguinchor",
        channel="AGENT",
        agent_id="A-0001",
    )
    tx_id = _envoyer_tx(producteur, cash_out)
    _attendre("select 1 from transactions where transaction_id = %s", (tx_id,), "CASH_OUT de 02:30")
    _attendre_lot("kpi", envoi)
    with _connect() as db:
        kpi = db.execute(
            "select 1 from kpi_minute where window_start = %s and region = 'Ziguinchor' "
            "and channel = 'AGENT'",
            (veille + timedelta(hours=2, minutes=30),),
        ).fetchone()
        r3 = db.execute(
            "select 1 from alerts where transaction_id = %s and rule_id = 'R3'", (tx_id,)
        ).fetchone()
    assert kpi is None, "CASH_OUT au-delà du watermark compté dans kpi_minute"
    assert r3 is not None, "R3 est sans état : l'alerte doit exister malgré le retard"

    # Rafale : 5 transferts à 12:00:00–12:00:40, puis un autre client à 12:03:50…
    rafale = "U-999993"
    midi = veille + timedelta(hours=12)
    for i, s in enumerate((0, 10, 20, 30, 40)):
        _envoyer_tx(producteur, _transfert(rafale, midi + timedelta(seconds=s), 10 + i))
    envoi = datetime.now(UTC)
    _envoyer_tx(producteur, _transfert("U-999994", midi + timedelta(minutes=3, seconds=50), 20))
    _attendre_lot("r1", envoi)
    # … puis le 6e transfert (12:00:50), 3 min en retard, dans le watermark → alerte R1
    _envoyer_tx(producteur, _transfert(rafale, midi + timedelta(seconds=50), 30))
    _attendre(
        "select 1 from alerts where rule_id = 'R1' and sender_id = %s "
        "and (details->>'nb_transferts')::int = 6",
        (rafale,),
        "alerte R1 de la rafale",
    )


# --- J12 : profil modifié pris en compte au lot suivant --------------------------


def _envoyer(producteur: Producer, montant: int) -> str:
    """Envoie un TRANSFER du client réservé, à l'heure réelle ; renvoie son transaction_id."""
    tx = Transaction(
        transaction_id=uuid.uuid4(),
        event_time=datetime.now(UTC),
        sender_id=CLIENT_J12,
        receiver_id="U-000001",
        type="TRANSFER",
        amount_xof=montant,
        region="Dakar",
        channel="APP",
        agent_id=None,
    )
    producteur.produce(TOPIC, key=tx.sender_id.encode(), value=tx.to_json().encode())
    assert producteur.flush(10) == 0
    return str(tx.transaction_id)


def _attendre_transaction(tx_id: str) -> float:
    """Attend la transaction en base ; renvoie le délai (s). Échec si le job ne suit pas."""
    debut = time.monotonic()
    while time.monotonic() - debut < DELAI_MAX_S:
        with _connect() as db:
            row = db.execute(
                "select 1 from transactions where transaction_id = %s", (tx_id,)
            ).fetchone()
        if row is not None:
            return time.monotonic() - debut
        time.sleep(0.5)
    pytest.fail(f"transaction {tx_id} absente après {DELAI_MAX_S} s : job arrêté ? (make stream)")


def _alertes_r2(tx_id: str) -> int:
    with _connect() as db:
        row = db.execute(
            "select count(*) from alerts where transaction_id = %s and rule_id = 'R2'", (tx_id,)
        ).fetchone()
    assert row is not None
    return int(row[0])


def test_j12_profil_modifie_vu_au_lot_suivant() -> None:
    with _connect() as db:
        db.execute(
            "insert into user_profiles (user_id, median_amount_xof, nb_tx_30j, home_region, "
            "first_seen, source) values (%s, 10000, 20, 'Dakar', %s, 'GENERATEUR') "
            "on conflict (user_id) do update set median_amount_xof = 10000, nb_tx_30j = 20",
            (CLIENT_J12, datetime.now(UTC) - timedelta(days=60)),
        )
    producteur = Producer(
        {"bootstrap.servers": os.environ["SENPAY_KAFKA_BOOTSTRAP_SERVERS"], "acks": "all"}
    )

    # (1) Témoin positif : 200 000 > 10 × 10 000, ≥ 50 000, 20 transactions → alerte R2.
    # 200 000 < 500 000 : R3 ne peut pas interférer.
    temoin = _envoyer(producteur, 200_000)
    delai_1 = _attendre_transaction(temoin)
    assert _alertes_r2(temoin) == 1, "témoin positif sans alerte R2 : la règle ne tourne pas"

    # (2) Médiane passée à 100 000 en base, sans toucher au job
    with _connect() as db:
        db.execute(
            "update user_profiles set median_amount_xof = 100000 where user_id = %s", (CLIENT_J12,)
        )

    # (3) Même montant : 200 000 ≤ 10 × 100 000 → pas d'alerte, transaction bien en base
    # (alertes et transactions sont validées dans la même transaction : l'absence est définitive)
    second = _envoyer(producteur, 200_000)
    delai_2 = _attendre_transaction(second)
    assert _alertes_r2(second) == 0, "alerte R2 malgré la médiane modifiée : profil en cache ?"
    print(f"J12 : délais de prise en compte {delai_1:.1f} s puis {delai_2:.1f} s")

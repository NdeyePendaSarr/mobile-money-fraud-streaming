-- Contrôle de kpi_minute pour un run du générateur (phase 5), lu par
-- scripts/stream_report.py (check_kpi). Paramètre : %(run_id)s.
-- Vérité = transactions valides en base (sans watermark) agrégées par minute ;
-- flux = kpi_minute (avec watermark). Attendu : aucune fenêtre surcomptée, et un
-- écart total ≤ nb_very_late (seuls des événements très en retard peuvent manquer).

WITH run AS (
    SELECT sim_start, sim_end, nb_very_late
    FROM generator_runs
    WHERE run_id = %(run_id)s
      AND ended_at IS NOT NULL
),
verite AS (
    SELECT date_bin('1 minute', t.event_time,
                    TIMESTAMPTZ '1970-01-01 00:00:00+00') AS window_start,
           t.region,
           t.channel,
           COUNT(*)::bigint          AS nb,
           SUM(t.amount_xof)::bigint AS montant
    FROM transactions AS t
    JOIN run AS r
      ON t.event_time >= r.sim_start
     AND t.event_time <  r.sim_end
    GROUP BY 1, 2, 3
),
flux AS (
    SELECT k.window_start,
           k.region,
           k.channel,
           k.nb_transactions::bigint AS nb,
           k.montant_total_xof       AS montant
    FROM kpi_minute AS k
    JOIN run AS r
      ON k.window_start >= date_bin('1 minute', r.sim_start,
                                    TIMESTAMPTZ '1970-01-01 00:00:00+00')
     AND k.window_start <  r.sim_end
),
comparaison AS (
    SELECT window_start,
           region,
           channel,
           COALESCE(v.nb, 0)      AS nb_verite,
           COALESCE(f.nb, 0)      AS nb_flux,
           COALESCE(v.montant, 0) AS montant_verite,
           COALESCE(f.montant, 0) AS montant_flux
    FROM verite AS v
    FULL OUTER JOIN flux AS f USING (window_start, region, channel)
)
SELECT
    COUNT(*) FILTER (WHERE nb_flux > nb_verite
                        OR montant_flux > montant_verite) AS nb_fenetres_surcomptees,
    COUNT(*) FILTER (WHERE nb_flux <> nb_verite
                        OR montant_flux <> montant_verite) AS nb_fenetres_en_ecart,
    COALESCE(SUM(nb_verite - nb_flux), 0)::bigint           AS ecart_nb,
    COALESCE(SUM(montant_verite - montant_flux), 0)::bigint AS ecart_montant_xof,
    COALESCE(SUM(nb_verite), 0)::bigint                     AS nb_verite_total,
    COALESCE(SUM(nb_flux), 0)::bigint                       AS nb_flux_total,
    (SELECT nb_very_late FROM run)                          AS nb_very_late
FROM comparaison;

-- lambda4 · typed RTC layer as views (ADR 0007): the SQL of the datalabs dbt models stg_rtc__classificacao +
-- silver.rtc_cclasstrib, stg_rtc__percentual_reducao + silver.rtc_percentual_reducao and gold.br_cclasstrib_lc214,
-- with {{ source() }} / {{ ref() }} resolved. Re-created by pipelines/rtc/rtc02_load.py after every load (the ref_rtc
-- tables are DROP CASCADE + CREATE when their columns change, which drops these views with them).

CREATE OR REPLACE VIEW rtc.rtc_cclasstrib AS
WITH cst_grupo AS (
    SELECT ts.trst_sitr_id AS sitr_id,
           CASE WHEN bool_or(t.tbto_sigla = 'IS') AND NOT bool_or(t.tbto_sigla <> 'IS')
                THEN 'IS' ELSE 'IBSCBS' END AS grupo_tributo
    FROM ref_rtc.tributo_situacao_tributaria AS ts
    JOIN ref_rtc.tributo AS t ON t.tbto_id = ts.trst_tbto_id
    GROUP BY ts.trst_sitr_id
),
tratamento AS (
    SELECT DISTINCT ON (tc.trcl_cltr_id) tc.trcl_cltr_id AS cltr_id, tt.trtr_descricao AS tratamento
    FROM ref_rtc.tratamento_classificacao AS tc
    JOIN ref_rtc.tratamento_tributario AS tt ON tt.trtr_id = tc.trcl_trtr_id
    ORDER BY tc.trcl_cltr_id, tc.trcl_inicio_vigencia DESC
),
fundamentacao AS (
    SELECT fc.fdcl_cltr_id AS cltr_id, string_agg(DISTINCT fl.fdlg_texto_curto, '; ') AS fundamentacao_legal
    FROM ref_rtc.fundamentacao_classificacao AS fc
    JOIN ref_rtc.fundamentacao_legal AS fl ON fl.fdlg_id = fc.fdcl_fdlg_id
    GROUP BY fc.fdcl_cltr_id
),
versao AS (
    SELECT sha, release, database_version, loaded_at FROM ctrl.rtc_carga ORDER BY loaded_at DESC, carga_id DESC LIMIT 1
)
SELECT c.cltr_id,
       coalesce(g.grupo_tributo, 'IBSCBS')                   AS grupo_tributo,
       s.sitr_cd                                             AS cst,
       s.sitr_descricao                                      AS descricao_cst,
       c.cltr_cd                                             AS cclasstrib,
       c.cltr_descricao                                      AS descricao,
       c.cltr_tipo_aliquota                                  AS tipo_aliquota,
       c.cltr_nomenclatura                                   AS nomenclatura,
       t.tratamento,
       c.cltr_anexo                                          AS anexo_lc214,
       EXISTS (SELECT 1 FROM ref_rtc.ncm_aplicavel AS n WHERE n.ncma_cltr_id = c.cltr_id) AS tem_lista_ncm,
       f.fundamentacao_legal,
       c.cltr_inicio_vigencia::date                          AS dt_inicio_vigencia,
       c.cltr_fim_vigencia::date                             AS dt_fim_vigencia,
       coalesce(c.cltr_fim_vigencia::date, date '9999-12-31') AS dt_fim_vigencia_efetiva,
       v.release                                             AS rtc_release,
       v.database_version                                    AS rtc_versao_base,
       v.sha                                                 AS rtc_sha,
       v.loaded_at                                           AS rtc_carregado_em
FROM ref_rtc.classificacao_tributaria AS c
JOIN ref_rtc.situacao_tributaria AS s ON s.sitr_id = c.cltr_sitr_id
LEFT JOIN cst_grupo AS g ON g.sitr_id = c.cltr_sitr_id
LEFT JOIN tratamento AS t ON t.cltr_id = c.cltr_id
LEFT JOIN fundamentacao AS f ON f.cltr_id = c.cltr_id
CROSS JOIN versao AS v;

CREATE OR REPLACE VIEW rtc.rtc_percentual_reducao AS
SELECT p.pere_id                                       AS reducao_id,
       p.pere_cltr_id                                  AS cltr_id,
       t.tbto_sigla                                    AS tributo,
       p.pere_valor::numeric(7,4)                      AS p_reducao,
       p.pere_inicio_vigencia::date                    AS dt_inicio_vigencia,
       p.pere_fim_vigencia::date                       AS dt_fim_vigencia,
       coalesce(p.pere_fim_vigencia::date, date '9999-12-31') AS dt_fim_vigencia_efetiva
FROM ref_rtc.percentual_reducao AS p
JOIN ref_rtc.tributo AS t ON t.tbto_id = p.pere_tbto_id;

CREATE OR REPLACE VIEW rtc.br_cclasstrib_lc214 AS
SELECT c.cltr_id, c.grupo_tributo, c.cst, c.cclasstrib, c.descricao AS cclasstrib_descricao,
       c.dt_inicio_vigencia, c.dt_fim_vigencia, f.fdlg_id, f.referencia, f.ordem, f.citacao, f.outcome,
       f.dispositivo_id, f.candidatos, d.rotulo, f.status_lei, d.texto AS texto_lei, f.texto_check,
       f.cobertura_texto, f.rtc_sha, f.law_sha256
FROM rtc.rtc_cclasstrib AS c
JOIN ref_rtc.fundamentacao_classificacao AS fc ON fc.fdcl_cltr_id = c.cltr_id
JOIN ai.rtc_lc214_fundamento AS f ON f.fdlg_id = fc.fdcl_fdlg_id
LEFT JOIN ai.lc214_dispositivo AS d ON d.dispositivo_id = f.dispositivo_id;

GRANT USAGE ON SCHEMA rtc TO grafana_ro, dbeaver_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA rtc TO grafana_ro, dbeaver_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA ref_rtc TO grafana_ro, dbeaver_ro;

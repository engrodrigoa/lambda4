{{ config(tags=['gold']) }}
-- fato x dim_posto, na base INTEIRA: todo posto_sk existe na dim E a versão cobre o dia da coleta. A dim é refeita
-- e pode remodelar versões antigas; a fato é incremental por mês, então uma chave pode sumir (órfã) ou continuar
-- existindo mas apontar para a versão errada (fora_da_vigencia) — o relationships só via o primeiro caso.
-- O post_hook anp_repair_fct_posto_sk corrige; sobrar linha aqui = dia sem versão ou reparo que não rodou.
select f.cnpj,
       f.posto_sk,
       case when f.posto_sk is null then 'sk_nula'
            when d.posto_sk is null then 'sk_inexistente'
            else 'fora_da_vigencia' end      as problema,
       count(*)                              as linhas,
       min(f.data_coleta)                    as primeira_data,
       max(f.data_coleta)                    as ultima_data
from {{ ref('fct_preco_diario') }} f
left join {{ ref('dim_posto') }} d on d.posto_sk = f.posto_sk
where f.posto_sk is null
   or d.posto_sk is null
   or f.data_coleta <  d.valid_from
   or f.data_coleta >= d.valid_to
group by 1, 2, 3

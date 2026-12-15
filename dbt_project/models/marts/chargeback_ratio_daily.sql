{{ config(materialized='table') }}  

select
    fact.transaction_date,  
    fact.provider,  
    provider.provider_name,  
    fact.country,  
    country.country_name,  
    coalesce(fact.mcc, 'unknown') as mcc,  
    coalesce(mcc.mcc_name, 'Unknown') as mcc_name,  
    countif(fact.is_captured) as captures,  
    countif(fact.is_chargebacked) as chargebacks,  
    safe_divide(countif(fact.is_chargebacked), countif(fact.is_captured)) as chargeback_ratio  
from {{ ref('fact_transactions') }} as fact  
left join {{ ref('dim_provider') }} as provider on fact.provider = provider.provider  
left join {{ ref('dim_country') }} as country on fact.country = country.country
left join {{ ref('dim_mcc') }} as mcc on fact.mcc = mcc.mcc
group by 1, 2, 3, 4, 5, 6, 7  
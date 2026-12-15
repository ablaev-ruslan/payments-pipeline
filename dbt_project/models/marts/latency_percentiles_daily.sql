{{ config(materialized='table') }}  

with quantiles as (  
    select
        transaction_date,  
        provider,  
        country,  
        count(auth_latency_ms) as measured,  
        approx_quantiles(auth_latency_ms, 100) as q  
    from {{ ref('fact_transactions') }}  
    group by 1, 2, 3  
)

select
    transaction_date,
    provider,
    country,
    measured,  
    q[offset(50)] as latency_p50_ms,  
    q[offset(95)] as latency_p95_ms,  
    q[offset(99)] as latency_p99_ms  
from quantiles
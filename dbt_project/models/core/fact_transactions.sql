{{ config(
    materialized='incremental',  
    unique_key='transaction_id',  
    incremental_strategy='merge',  
    partition_by={'field': 'transaction_date', 'data_type': 'date'}  
) }}

with events as (  
    select * from {{ ref('stg_payment_events') }}  
    {% if is_incremental() %}  
    where event_date >= date_sub((select max(transaction_date) from {{ this }}), interval 45 day)  
    {% endif %}
)

select
    transaction_id,  
    max(if(event_type = 'authorization', merchant_id, null)) as merchant_id,  
    max(if(event_type = 'authorization', provider, null)) as provider,  
    max(if(event_type = 'authorization', country, null)) as country,  
    max(if(event_type = 'authorization', mcc, null)) as mcc,  
    max(if(event_type = 'authorization', card_bin, null)) as card_bin,  
    max(if(event_type = 'authorization', currency, null)) as currency,  
    max(if(event_type = 'authorization', amount, null)) as amount,  
    countif(event_type = 'authorization' and status = 'approved') > 0 as is_approved,  
    max(if(event_type = 'authorization', decline_reason, null)) as decline_reason,  
    max(if(event_type = 'authorization', latency_ms, null)) as auth_latency_ms,  
    date(min(if(event_type = 'authorization', event_time, null))) as transaction_date,  
    min(if(event_type = 'authorization', event_time, null)) as authorized_at,  
    countif(event_type = 'capture') > 0 as is_captured,  
    min(if(event_type = 'capture', event_time, null)) as captured_at,  
    countif(event_type = 'refund') > 0 as is_refunded,  
    min(if(event_type = 'refund', event_time, null)) as refunded_at,  
    countif(event_type = 'chargeback') > 0 as is_chargebacked,  
    min(if(event_type = 'chargeback', event_time, null)) as chargebacked_at  
from events
group by transaction_id  
having countif(event_type = 'authorization') > 0  
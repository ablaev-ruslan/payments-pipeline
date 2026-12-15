with history as (
    select
        event_id, 
        transaction_id,  
        event_type,  
        merchant_id,  
        provider,  
        country,  
        mcc,  
        card_bin,  
        amount,  
        currency,  
        status,  
        decline_reason,  
        cast(latency_ms as int64) as latency_ms,  
        event_time,  
        event_date,  
        'history' as record_source  
    from {{ source('raw', 'payment_events') }}  
),

stream as (  
    select
        event_id,
        transaction_id,
        event_type,
        merchant_id,
        provider,
        country,
        mcc,
        card_bin,
        amount,
        currency,
        status,
        decline_reason,
        cast(latency_ms as int64) as latency_ms,  
        event_time,
        event_date,
        'stream' as record_source  
    from {{ source('raw', 'payment_events_stream') }}  
)

select * from history  
union all  
select * from stream
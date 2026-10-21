-- Измерение: способ оплаты (коды из словаря TLC).
select
    payment_type_id,
    payment_type
from {{ ref('payment_types') }}

select    -- customer columns from OBT
    distinct
    order_item_id,
    quantity,
    unit_price,
    line_amount,
    order_item_created_timestamp,
    order_item_updated_timestamp,
    order_item_is_active,
    order_item_processed_at,
    current_timestamp() as order_gold_processed_at
from 
    {{ref('obt_business')}}
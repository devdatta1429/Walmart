{{ config(severity='warn') }}

select 1
from 
    {{ ref('obt_business') }} as obt
where
    obt.order_id is Null
or 
    obt.product_id is Null
or 
    obt.employee_id is Null
or 
    obt.store_id is Null
or 
    obt.order_item_id is Null
or  
    obt.customer_id is Null

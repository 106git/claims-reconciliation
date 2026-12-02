with histories as (
    select customer_id as entity_id,valid_from,valid_to,is_current,'customer' as entity from {{ ref('dim_customer') }}
    union all
    select policy_id,valid_from,valid_to,is_current,'policy' from {{ ref('dim_policy') }}
), checked as (
    select *,lead(valid_from) over(partition by entity,entity_id order by valid_from) as next_start,
           sum(case when is_current then 1 else 0 end) over(partition by entity,entity_id) as current_count
    from histories
)
select * from checked where current_count!=1 or valid_to<=valid_from or valid_to is distinct from next_start

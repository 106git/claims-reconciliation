select cast(strftime(calendar_date,'%Y%m%d') as integer) as date_key,
       cast(calendar_date as date) as calendar_date, year(calendar_date) as year,
       month(calendar_date) as month_number, monthname(calendar_date) as month_name,
       quarter(calendar_date) as quarter, strftime(calendar_date,'%Y-%m') as year_month
from generate_series(date '2025-01-01', date '2027-12-31',interval 1 day) as t(calendar_date)

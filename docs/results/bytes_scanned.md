# Bytes scanned: partitioning and clustering

Query: last 7 days of spend for one campaign on mobile.

```sql
select cost_date, sum(clicks) as clicks, sum(cost_usd) as spend_usd
from `{table}`
where cost_date >= date_sub(current_date(), interval 7 day)
  and campaign_id = 'cmp_101' and device = 'mobile'
group by cost_date
```

| table layout | bytes processed |
|---|---|
| unpartitioned copy | 453.6 MB |
| partitioned by cost_date, clustered by campaign_id, device | 56.7 MB |

**88% fewer bytes scanned.**

"""Cache GA4 sessions per campaign per (rebased) day to data/cache/campaign_sessions.csv.
The ads generator scales clicks by these, so spend follows real traffic and ROAS
looks believable. Run once after `make ga4`.

    python -m loaders.cache_campaign_sessions
"""
from common.bq import client
from common.config import CAMPAIGN_SESSIONS_CACHE, RAW_DATASET, project_id

SQL = """
-- campaign is not on session_start in this export, so take the first non-null value
-- from any event in the session (same rule as int_sessions)
with sessions as (
  select
    user_pseudo_id,
    (select value.int_value from unnest(event_params) where key = 'ga_session_id') as ga_session_id,
    min(event_dt) as session_date,
    array_agg((select value.string_value from unnest(event_params) where key = 'campaign')
              ignore nulls order by event_ts limit 1)[safe_offset(0)] as campaign
  from `{project}.{raw}.ga4_events`
  group by 1, 2
  having ga_session_id is not null
)
select
  session_date as date,
  coalesce(campaign, '(not set)') as campaign_name,
  count(*) as sessions
from sessions
group by 1, 2
order by 1, 2
"""


def main() -> None:
    df = client().query(SQL.format(project=project_id(), raw=RAW_DATASET)).to_dataframe()
    CAMPAIGN_SESSIONS_CACHE.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(CAMPAIGN_SESSIONS_CACHE, index=False)
    print(f"wrote {len(df)} rows to {CAMPAIGN_SESSIONS_CACHE}")
    print(df.groupby("campaign_name")["sessions"].sum().sort_values(ascending=False).to_string())


if __name__ == "__main__":
    main()

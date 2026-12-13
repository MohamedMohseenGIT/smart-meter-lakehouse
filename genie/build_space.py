"""Build the Genie space definition (JSON) for the smart-meter gold layer.

Usage:  python genie/build_space.py > /tmp/space.json
Then:   databricks genie create-space <warehouse_id> "$(cat /tmp/space.json)" --title ...
dim_customer is left out on purpose (postal_code + city = quasi-identifiers).
"""
import json
import sys
import uuid

S = sys.argv[1] if len(sys.argv) > 1 else "workspace.dev_mailtomohseen_sm_gold"


def _id():
    return uuid.uuid4().hex


TABLES = {
    "fact_daily_consumption": "Daily electricity per meter (grain: meter x day). kwh_import = taken "
    "from grid, kwh_export = solar injected, energy_cost_eur = cost of the day. completeness_pct = share "
    "of 15-min readings received. Join dim_date on date_key, dim_tariff on tariff_plan.",
    "v_daily_region_consumption": "Daily totals per Belgian region (Flanders, Wallonia, Brussels) and "
    "tariff plan. Prefer this view for regional and trend questions.",
    "dim_tariff": "Tariff plans: fixed, variable (monthly indexed), dynamic (hourly day-ahead). "
    "Show tariff_name to users.",
    "dim_date": "Calendar: year, month, iso_week, day_name, is_weekend, is_be_public_holiday.",
    "grid_daily": "Belgian day-ahead market per day: avg/min/max price in EUR/MWh, renewable_share 0-1. "
    "Join on market_local_date = reading_date.",
    "meter_anomalies": "Meter-days flagged as abnormal: anomaly_type spike or flatline, z_score vs the "
    "meter's own last 28 days, hist_mean = normal daily kWh.",
}

INSTRUCTIONS = """- Data is synthetic smart-meter data for a Belgian energy supplier.
- Regions are Flanders, Wallonia and Brussels. Rows with a null region are unknown; label them 'Unknown'.
- "Usage" or "consumption" means kwh_import. "Solar" or "injection" means kwh_export.
- Date windows like "last week" or "last month" are relative to the latest reading_date in the data, not today.
- Round kWh to 1 decimal and euros to 2 decimals.
- Never show customer_key or customer_sk in results; aggregate instead. meter_id may be shown.
- For anomaly questions use meter_anomalies; a spike is unusually high usage, a flatline is near-zero usage.
"""

EXAMPLES = [
    ("Total consumption per region last month",
     f"SELECT coalesce(region,'Unknown') AS region, round(sum(kwh_import),1) AS kwh\n"
     f"FROM {S}.v_daily_region_consumption\n"
     f"WHERE reading_date > (SELECT add_months(max(reading_date), -1) FROM {S}.v_daily_region_consumption)\n"
     f"GROUP BY 1 ORDER BY kwh DESC"),
    ("How many anomalies per type per week?",
     f"SELECT date_trunc('week', reading_date) AS week, anomaly_type, count(*) AS anomalies\n"
     f"FROM {S}.meter_anomalies GROUP BY 1, 2 ORDER BY 1, 2"),
]

JOINS = [
    ("fact_daily_consumption", "dim_tariff", "`fact_daily_consumption`.`tariff_plan` = `dim_tariff`.`tariff_plan`"),
    ("fact_daily_consumption", "dim_date", "`fact_daily_consumption`.`date_key` = `dim_date`.`date_key`"),
    ("fact_daily_consumption", "grid_daily",
     "`fact_daily_consumption`.`reading_date` = `grid_daily`.`market_local_date`"),
]

space = {
    "version": 2,
    "config": {"sample_questions": sorted(
        [{"id": _id(), "question": [q]} for q in [
            "Which region used the most electricity last month?",
            "How does weekend consumption compare to weekdays?",
            "Which meters had the most anomalies?",
            "Does solar injection go up when the day-ahead price is low?",
        ]], key=lambda x: x["id"])},
    "data_sources": {"tables": [
        {"identifier": f"{S}.{t}", "description": [d]} for t, d in sorted(TABLES.items())]},
    "instructions": {
        "text_instructions": [{"id": _id(), "content": [INSTRUCTIONS]}],
        "example_question_sqls": sorted(
            [{"id": _id(), "question": [q], "sql": [s]} for q, s in EXAMPLES], key=lambda x: x["id"]),
        "join_specs": sorted([
            {"id": _id(), "left": {"identifier": f"{S}.{a}", "alias": a},
             "right": {"identifier": f"{S}.{b}", "alias": b},
             "sql": [cond, "--rt=FROM_RELATIONSHIP_TYPE_MANY_TO_ONE--"]}
            for a, b, cond in JOINS], key=lambda x: x["id"]),
    },
}
print(json.dumps(space))

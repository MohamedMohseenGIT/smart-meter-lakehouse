import pytest
from sql_guard import UnsafeSQL, guard_select

ALLOWED = {"fact_daily_consumption", "dim_tariff"}


def test_select_is_wrapped_with_limit():
    out = guard_select("SELECT region, SUM(kwh_import) FROM fact_daily_consumption GROUP BY region;", ALLOWED, 50)
    assert out.startswith("SELECT * FROM (SELECT region")
    assert out.endswith("LIMIT 50")


def test_cte_and_join_on_allowed_tables_pass():
    sql = """WITH t AS (SELECT tariff_plan, SUM(kwh_import) kwh FROM fact_daily_consumption GROUP BY 1)
             SELECT t.*, d.tariff_name FROM t JOIN dim_tariff d USING (tariff_plan)"""
    assert "LIMIT 100" in guard_select(sql, ALLOWED)


def test_extract_from_is_not_a_table():
    sql = "SELECT EXTRACT(MONTH FROM reading_date) m, SUM(kwh_import) FROM fact_daily_consumption GROUP BY 1"
    assert "LIMIT" in guard_select(sql, ALLOWED)


@pytest.mark.parametrize("sql, reason", [
    ("DELETE FROM fact_daily_consumption", "only SELECT"),
    ("SELECT 1; DROP TABLE dim_tariff", "one statement"),
    ("SELECT * FROM dim_customer", "not allowed"),
    ("SELECT * FROM workspace.sm_silver.customer_pii", "short table names"),
    ("WITH x AS (SELECT 1) INSERT INTO dim_tariff SELECT * FROM x", "INSERT"),
    ("", "empty"),
])
def test_unsafe_queries_are_rejected(sql, reason):
    with pytest.raises(UnsafeSQL, match=reason):
        guard_select(sql, ALLOWED)

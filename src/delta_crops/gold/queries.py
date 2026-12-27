"""Analytical sample query over Gold and Silver Delta Lake tables."""

from __future__ import annotations

from pathlib import Path

from delta_crops.engine.delta_io import delta_scan_sql
from delta_crops.gold.weekly import anomaly_table_path, weather_table_path_gold, weekly_table_path
from delta_crops.transform.cells import cells_path

SAMPLE_QUERY = """
WITH cw AS (
  SELECT w.week_start,
         w.iso_week,
         count(*) FILTER (WHERE w.status = 'ok') AS cells_ok,
         count(*)                               AS cropland_cells,
         avg(w.ndvi_mean)                       AS ndvi_mean,
         avg(a.anomaly)                         AS anomaly_mean
  FROM {weekly} w
  JOIN {cells} c USING (cell_id)
  LEFT JOIN {anomaly} a
    ON a.cell_id = w.cell_id AND a.year = w.year AND a.iso_week = w.iso_week
  WHERE w.year = {year} AND c.is_cropland
  GROUP BY 1, 2
)
SELECT cw.week_start,
       round(100.0 * cw.cells_ok / cw.cropland_cells, 1) AS coverage_pct,
       round(cw.ndvi_mean, 3) AS ndvi,
       round(cw.anomaly_mean, 3) AS anomaly,
       ww.heatwave_days,
       round(ww.temp_max_mean_c, 1) AS tmax_mean,
       round(ww.precip_sum_mm, 1) AS rain_mm
FROM cw
JOIN {weather} ww ON ww.year = {year} AND ww.iso_week = cw.iso_week
ORDER BY 1
"""


def sample_query(root: Path, year: int) -> str:
    """Render the documented query for one year against Delta Lake tables."""
    return SAMPLE_QUERY.format(
        year=int(year),
        weekly=delta_scan_sql(weekly_table_path(root)),
        anomaly=delta_scan_sql(anomaly_table_path(root)),
        weather=delta_scan_sql(weather_table_path_gold(root)),
        cells=delta_scan_sql(cells_path(root)),
    )

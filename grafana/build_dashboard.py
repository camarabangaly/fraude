import json

DS = {"type": "mysql", "uid": "mysql"}
TF = "$__timeFilter(scored_at)"
G = "$__timeGroupAlias(scored_at,'10s')"


def panel(i, title, kind, sql, x, y, w, h, fmt="table"):
    target = {"refId": "A", "datasource": DS, "format": fmt, "rawQuery": True,
              "editorMode": "code", "rawSql": sql}
    return {"id": i, "title": title, "type": kind, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target]}


panels = [
    panel(1, "Transactions", "stat", f"SELECT COUNT(*) AS n FROM predictions WHERE {TF}", 0, 0, 6, 4),
    panel(2, "Alertes", "stat", f"SELECT COUNT(*) AS n FROM alerts WHERE {TF}", 6, 0, 6, 4),
    panel(3, "Traitées en moins de 2 s (%)", "stat",
          f"SELECT 100*AVG(latency_ms < 2000) AS pct FROM predictions WHERE {TF}", 12, 0, 6, 4),
    panel(4, "Dernière version utilisée", "stat",
          "SELECT model_version FROM predictions ORDER BY scored_at DESC LIMIT 1", 18, 0, 6, 4),
    panel(5, "Débit et alertes par seconde", "timeseries",
          f'SELECT {G}, COUNT(*)/10 AS "transactions", SUM(is_alert)/10 AS "alertes" '
          f"FROM predictions WHERE {TF} GROUP BY 1 ORDER BY 1", 0, 4, 12, 8, "time_series"),
    panel(6, "Latence (ms)", "timeseries",
          f'SELECT {G}, AVG(latency_ms) AS "moyenne", MAX(latency_ms) AS "max" '
          f"FROM predictions WHERE {TF} GROUP BY 1 ORDER BY 1", 12, 4, 12, 8, "time_series"),
    panel(7, "Dernières alertes", "table",
          "SELECT ts, amount, merchant, country, ROUND(score,3) AS score "
          f"FROM alerts WHERE {TF} ORDER BY scored_at DESC LIMIT 50", 0, 12, 14, 10),
    panel(8, "Contrôles de dérive", "table",
          "SELECT checked_at, ROUND(100*drift_share,1) AS derive_pct, drifted "
          "FROM drift_reports ORDER BY id DESC LIMIT 20", 14, 12, 10, 10),
]
dashboard = {"uid": "fraude", "title": "Fraude en temps réel", "refresh": "5s",
             "time": {"from": "now-6h", "to": "now"}, "schemaVersion": 39, "panels": panels}
with open("grafana/dashboards/fraud.json", "w") as f:
    json.dump(dashboard, f, indent=1)

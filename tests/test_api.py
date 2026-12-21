from fastapi.testclient import TestClient
import src.api.app as api

client = TestClient(api.app)


class FakeResult:
    def __init__(self, rows):
        self._rows = rows

    def mappings(self):
        return self

    def all(self):
        return self._rows


class FakeConnection:
    def __init__(self, rows=None, fail=False):
        self._rows = rows or []
        self._fail = fail

    def __enter__(self):
        if self._fail:
            raise RuntimeError("PostgreSQL no disponible")
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, *args, **kwargs):
        return FakeResult(self._rows)


class FakeEngine:
    def __init__(self, rows=None, fail=False):
        self._rows = rows or []
        self._fail = fail

    def connect(self):
        return FakeConnection(self._rows, self._fail)


def test_health_ok(monkeypatch):
    monkeypatch.setattr(api, "engine", FakeEngine())
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "database": "connected", "layer": "gold"}


def test_health_bd_caida_devuelve_503(monkeypatch):
    monkeypatch.setattr(api, "engine", FakeEngine(fail=True))
    response = client.get("/health")

    assert response.status_code == 503


def test_latest_devuelve_cotizaciones_y_metricas_gold(monkeypatch):
    filas_mock = [
        {
            "fecha_actualizacion": "2026-12-18",
            "moneda_base": "EUR",
            "moneda_destino": "USD",
            "tasa_cambio": 1.0704,
            "variacion_diaria_pct": -0.07,
            "media_movil_7d": 1.0754,
            "media_movil_30d": 1.0918,
            "volatilidad_30d": 0.32,
        }
    ]
    monkeypatch.setattr(api, "engine", FakeEngine(rows=filas_mock))

    response = client.get("/divisas/latest")

    assert response.status_code == 200
    assert response.json() == filas_mock


def test_latest_sin_datos_devuelve_404(monkeypatch):
    monkeypatch.setattr(api, "engine", FakeEngine(rows=[]))
    response = client.get("/divisas/latest")

    assert response.status_code == 404


def test_historico_normaliza_minusculas_y_soporta_null(monkeypatch):
    filas_mock = [
        {
            "fecha_actualizacion": "2026-12-01",
            "moneda_base": "EUR",
            "moneda_destino": "GBP",
            "tasa_cambio": 0.8365,
            "variacion_diaria_pct": None,
            "media_movil_7d": None,
            "media_movil_30d": None,
            "volatilidad_30d": None,
        }
    ]
    monkeypatch.setattr(api, "engine", FakeEngine(rows=filas_mock))

    response = client.get("/divisas/gbp/historico?dias=5")

    assert response.status_code == 200
    dato = response.json()[0]
    assert dato["moneda_destino"] == "GBP"
    assert dato["variacion_diaria_pct"] is None
    assert dato["media_movil_7d"] is None
    assert dato["media_movil_30d"] is None
    assert dato["volatilidad_30d"] is None


def test_historico_divisa_no_soportada_devuelve_404():
    response = client.get("/divisas/BTC/historico")
    assert response.status_code == 404


def test_historico_parametro_dias_fuera_de_rango_devuelve_422():
    assert client.get("/divisas/USD/historico?dias=0").status_code == 422
    assert client.get("/divisas/USD/historico?dias=500").status_code == 422


def test_ops_runs_devuelve_historial_auditoria(monkeypatch):
    filas_mock = [
        {
            "run_id": 2,
            "modo": "ventana_movil",
            "dias_ventana": 30,
            "inicio_utc": "2026-12-20 19:58:50.035921",
            "fin_utc": "2026-12-20 19:58:50.480800",
            "duracion_seg": 0.44,
            "filas_bronze": 609,
            "filas_silver": 609,
            "filas_descartadas_dq": 0,
            "anomalias_dq": 0,
            "filas_gold": 184,
            "estado": "SUCCESS",
            "mensaje_error": None,
        },
        {
            "run_id": 1,
            "modo": "reprocesar",
            "dias_ventana": None,
            "inicio_utc": "2026-12-20 19:58:49.060679",
            "fin_utc": "2026-12-20 19:58:49.600016",
            "duracion_seg": 0.54,
            "filas_bronze": 1276,
            "filas_silver": 1276,
            "filas_descartadas_dq": 0,
            "anomalias_dq": 0,
            "filas_gold": 176,
            "estado": "SUCCESS",
            "mensaje_error": None,
        },
    ]
    monkeypatch.setattr(api, "engine", FakeEngine(rows=filas_mock))

    response = client.get("/ops/runs?limite=5")

    assert response.status_code == 200
    assert response.json() == filas_mock


def test_ops_runs_parametro_limite_fuera_de_rango_devuelve_422():
    assert client.get("/ops/runs?limite=0").status_code == 422
    assert client.get("/ops/runs?limite=101").status_code == 422
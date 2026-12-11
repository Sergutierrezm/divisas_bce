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


def test_latest_devuelve_cotizaciones(monkeypatch):
    filas_mock = [
        {
            "fecha_actualizacion": "2026-12-04",
            "moneda_base": "EUR",
            "moneda_destino": "USD",
            "tasa_cambio": 1.06,
            "variacion_diaria_pct": -0.45,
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
            "tasa_cambio": 0.83,
            "variacion_diaria_pct": None,
        }
    ]
    monkeypatch.setattr(api, "engine", FakeEngine(rows=filas_mock))

    response = client.get("/divisas/gbp/historico?dias=5")

    assert response.status_code == 200
    assert response.json()[0]["moneda_destino"] == "GBP"
    assert response.json()[0]["variacion_diaria_pct"] is None


def test_historico_divisa_no_soportada_devuelve_404():
    response = client.get("/divisas/BTC/historico")
    assert response.status_code == 404


def test_historico_parametro_dias_fuera_de_rango_devuelve_422():
    assert client.get("/divisas/USD/historico?dias=0").status_code == 422
    assert client.get("/divisas/USD/historico?dias=500").status_code == 422
from __future__ import annotations

import csv
import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import requests
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret


TZ = ZoneInfo("America/Sao_Paulo")
AUDIT_DIR = Path(os.getenv("AUDIT_DIR", "/app/audit"))
CARTEIRA_PATH = Path(os.getenv("CARTEIRA_PATH", "/app/carteira.csv"))
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPEN_WEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"


def reference_date(value: str | None = None) -> date:
    if value:
        return date.fromisoformat(value)
    return datetime.now(TZ).date()


def ensure_collection_date_is_today(
    data_ref: date,
    today: date | None = None,
) -> None:
    current_date = today or datetime.now(TZ).date()
    if data_ref != current_date:
        raise ValueError(
            "A coleta consulta clima atual e previsao; "
            f"reference_date_text deve ser a data atual ({current_date.isoformat()}). "
            "Para reprocessar uma data passada, use o JSON de auditoria existente "
            "no flow de indenizacao."
        )


def audit_path(data_ref: date) -> Path:
    return AUDIT_DIR / f"{data_ref.isoformat()}.json"


def safe_api_error(api_name: str) -> RuntimeError:
    return RuntimeError(f"{api_name}: falha na resposta HTTP")


@task(retries=3, retry_delay_seconds=10)
def capture_open_meteo(
    latitude: float,
    longitude: float,
    reference_date_text: str,
) -> dict[str, Any]:
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "past_days": 30,
        "forecast_days": 7,
        "daily": "precipitation_sum",
        "current": "temperature_2m",
        "timezone": "America/Sao_Paulo",
    }
    try:
        response = requests.get(OPEN_METEO_URL, params=params, timeout=20)
        response.raise_for_status()
        payload = response.json()
    except requests.RequestException:
        raise safe_api_error("Open-Meteo")
    except ValueError:
        raise RuntimeError("Open-Meteo: resposta JSON invalida")

    daily = payload.get("daily", {})
    dates = daily.get("time", [])
    precipitation = daily.get("precipitation_sum", [])
    data_ref = date.fromisoformat(reference_date_text)
    accumulated = 0.0
    forecast = 0.0

    for day_text, rain in zip(dates, precipitation):
        day = date.fromisoformat(day_text)
        if data_ref - timedelta(days=30) <= day < data_ref:
            accumulated += float(rain or 0)
        if data_ref <= day <= data_ref + timedelta(days=6):
            forecast += float(rain or 0)

    temperature = payload.get("current", {}).get("temperature_2m")
    if temperature is None:
        raise RuntimeError("Open-Meteo: temperatura atual ausente")

    return {
        "accumulated_rain_mm": accumulated,
        "forecast_rain_7d_mm": forecast,
        "temperature_c": float(temperature),
    }


@task(retries=3, retry_delay_seconds=10)
def capture_open_weather(latitude: float, longitude: float) -> float:
    secret = Secret.load("openweather-api")
    api_key = secret.get()
    if not api_key:
        raise RuntimeError("OpenWeatherMap: chave nao configurada")

    params = {
        "lat": latitude,
        "lon": longitude,
        "appid": api_key,
        "units": "metric",
    }
    try:
        response = requests.get(OPEN_WEATHER_URL, params=params, timeout=20)
        response.raise_for_status()
        payload = response.json()
    except requests.RequestException:
        raise RuntimeError("OpenWeatherMap: falha na resposta HTTP") from None
    except ValueError:
        raise RuntimeError("OpenWeatherMap: resposta JSON invalida")

    try:
        return float(payload["main"]["temp"])
    except (KeyError, TypeError, ValueError):
        raise RuntimeError("OpenWeatherMap: temperatura atual ausente")


@task(retries=3, retry_delay_seconds=10)
def capture_municipio(
    municipio: str,
    latitude: float,
    longitude: float,
    reference_date_text: str,
) -> dict[str, Any]:
    try:
        meteo = capture_open_meteo(latitude, longitude, reference_date_text)
        weather_temperature = capture_open_weather(latitude, longitude)
    except Exception as exc:
        return {
            "municipio": municipio,
            "latitude": latitude,
            "longitude": longitude,
            "success": False,
            "failure": str(exc),
        }

    difference = abs(meteo["temperature_c"] - weather_temperature)
    suspicious = difference > 3
    result = {
        "municipio": municipio,
        "latitude": latitude,
        "longitude": longitude,
        "success": True,
        "failure": None,
        "suspect": suspicious,
        "temperature_difference_c": round(difference, 2),
        "open_meteo": meteo,
        "openweathermap": {
            "temperature_c": weather_temperature,
        },
    }
    if suspicious:
        get_run_logger().warning(
            "Municipio suspeito: %s (diferenca=%.2f C)",
            municipio,
            difference,
        )
    return result


def load_municipios() -> list[dict[str, Any]]:
    municipios: dict[str, dict[str, Any]] = {}
    with CARTEIRA_PATH.open("r", encoding="utf-8-sig", newline="") as file:
        for row in csv.DictReader(file):
            key = (row["municipio"], row["latitude"], row["longitude"])
            municipios[str(key)] = {
                "municipio": row["municipio"],
                "latitude": float(row["latitude"]),
                "longitude": float(row["longitude"]),
            }
    return list(municipios.values())


@task
def persist_collection(data_ref: date, collection: dict[str, Any]) -> str:
    AUDIT_DIR.mkdir(parents=True, exist_ok=True)
    path = audit_path(data_ref)
    path.write_text(
        json.dumps(collection, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return str(path)


@flow(name="Coleta Climatica")
def coleta_climatica(reference_date_text: str | None = None) -> dict[str, Any]:
    logger = get_run_logger()
    data_ref = reference_date(reference_date_text)
    ensure_collection_date_is_today(data_ref)
    municipalities = load_municipios()

    futures = capture_municipio.map(
        municipio=[item["municipio"] for item in municipalities],
        latitude=[item["latitude"] for item in municipalities],
        longitude=[item["longitude"] for item in municipalities],
        reference_date_text=[data_ref.isoformat() for _ in municipalities],
    )
    captured = [future.result() for future in futures]

    failures = [item for item in captured if not item["success"]]
    for item in failures:
        logger.warning(
            "Municipio com falha: %s (%s)",
            item["municipio"],
            item["failure"],
        )

    failure_ratio = len(failures) / len(captured) if captured else 1
    collection_success = failure_ratio <= 0.20
    collection = {
        "reference_date": data_ref.isoformat(),
        "collection_status": "success" if collection_success else "failed",
        "failure_ratio": round(failure_ratio, 4),
        "municipios": captured,
        "decisions": None,
    }
    audit_file = persist_collection(data_ref, collection)
    logger.info("Resultado da coleta gravado em %s", audit_file)

    if not collection_success:
        raise RuntimeError(
            f"Coleta encerrada com falha: {len(failures)} de "
            f"{len(captured)} municipios falharam "
            f"({failure_ratio:.1%}, limite=20%)"
        )

    return collection


def load_policies() -> list[dict[str, Any]]:
    policies = []
    with CARTEIRA_PATH.open("r", encoding="utf-8-sig", newline="") as file:
        for row in csv.DictReader(file):
            policies.append(
                {
                    "apolice": row["apolice"],
                    "municipio": row["municipio"],
                    "uf": row["uf"],
                    "latitude": float(row["latitude"]),
                    "longitude": float(row["longitude"]),
                    "cultura": row["cultura"],
                    "limite_chuva_mm": float(row["limite_chuva_mm"]),
                    "valor_segurado": float(row["valor_segurado"]),
                    "fator": float(row["fator"]),
                }
            )
    return policies


@task
def calculate_decisions(collection: dict[str, Any]) -> dict[str, Any]:
    municipios = {
        item["municipio"]: item
        for item in collection["municipios"]
    }
    indemnizations = []
    alerts = []
    manual_review = []

    for policy in load_policies():
        municipality = municipios.get(policy["municipio"])
        if municipality is None:
            manual_review.append(
                {
                    "apolice": policy["apolice"],
                    "municipio": policy["municipio"],
                    "reason": "municipio nao encontrado na coleta",
                }
            )
            continue

        if not municipality["success"] or municipality["suspect"]:
            reason = "falha na coleta" if not municipality["success"] else "municipio suspeito"
            manual_review.append(
                {
                    "apolice": policy["apolice"],
                    "municipio": policy["municipio"],
                    "reason": reason,
                }
            )
            continue

        accumulated = municipality["open_meteo"]["accumulated_rain_mm"]
        forecast = municipality["open_meteo"]["forecast_rain_7d_mm"]
        limit = policy["limite_chuva_mm"]

        if accumulated < limit:
            amount = policy["valor_segurado"] * policy["fator"]
            indemnizations.append(
                {
                    "apolice": policy["apolice"],
                    "municipio": policy["municipio"],
                    "accumulated_rain_mm": round(accumulated, 2),
                    "limit_mm": limit,
                    "amount": round(amount, 2),
                }
            )
        elif limit <= accumulated <= 1.2 * limit and forecast < 5:
            alerts.append(
                {
                    "apolice": policy["apolice"],
                    "municipio": policy["municipio"],
                    "accumulated_rain_mm": round(accumulated, 2),
                    "limit_mm": limit,
                    "forecast_rain_7d_mm": round(forecast, 2),
                }
            )

    return {
        "indemnizations": indemnizations,
        "alerts": alerts,
        "manual_review": manual_review,
    }


@task
def persist_decisions(data_ref: date, decisions: dict[str, Any]) -> str:
    path = audit_path(data_ref)
    collection = json.loads(path.read_text(encoding="utf-8"))
    collection["decisions"] = decisions
    path.write_text(
        json.dumps(collection, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return str(path)


@flow(name="Calculo de Indenizacoes")
def indenizacao(reference_date_text: str | None = None) -> dict[str, Any]:
    logger = get_run_logger()
    data_ref = reference_date(reference_date_text)
    path = audit_path(data_ref)
    if not path.exists():
        raise RuntimeError(
            f"Resultado da coleta nao encontrado para {data_ref.isoformat()}"
        )

    collection = json.loads(path.read_text(encoding="utf-8"))
    if collection.get("reference_date") != data_ref.isoformat():
        raise RuntimeError(
            f"A data de referencia no arquivo de coleta nao corresponde "
            f"a {data_ref.isoformat()}"
        )
    if collection["collection_status"] != "success":
        raise RuntimeError(
            f"A coleta de {data_ref.isoformat()} nao terminou com sucesso"
        )

    decisions = calculate_decisions(collection)
    audit_file = persist_decisions(data_ref, decisions)

    logger.info(
        "Indenizacoes (%s): %s",
        len(decisions["indemnizations"]),
        decisions["indemnizations"],
    )
    logger.info(
        "Alertas (%s): %s",
        len(decisions["alerts"]),
        decisions["alerts"],
    )
    logger.info(
        "Conferencia manual (%s): %s",
        len(decisions["manual_review"]),
        decisions["manual_review"],
    )
    logger.info("Decisoes gravadas em %s", audit_file)
    return decisions

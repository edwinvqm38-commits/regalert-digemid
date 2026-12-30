"""Que IA revisa los POES: DeepSeek (por defecto), Claude u OpenAI.

Se elige con POES_IA ("deepseek", "claude" u "openai") y, si hace falta,
POES_IA_MODELO. Los workflows ponen "claude" solos cuando existe el secreto
ANTHROPIC_API_KEY. La clave se lee del entorno y nunca se escribe en el log.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from scripts.deepseek_modelo import DEEPSEEK_MODEL, PARAMETROS_MODELO

# En Claude y OpenAI el limite incluye el razonamiento, por eso es mas alto.
MAX_TOKENS_CON_RAZONAMIENTO = 16000

# US$ por millon de tokens (entrada, salida). Verificado el 2026-12-30:
# https://platform.claude.com/docs/en/about-claude/pricing
# https://developers.openai.com/api/docs/pricing
# https://api-docs.deepseek.com/quick_start/pricing (tarifa pico)
PRECIOS = {
    DEEPSEEK_MODEL: (0.30, 1.20),
    "claude-haiku-5-5": (0.10, 0.50),
    "claude-sonnet-5-6": (2.0, 10.0),
    "claude-opus-5-6": (4.0, 20.0),
    "gpt-6.1-sol": (2.0, 10.0),
}


@dataclass(frozen=True)
class Proveedor:
    nombre: str
    variable_clave: str
    url: str
    modelo: str
    saldo: str


PROVEEDORES = {
    "deepseek": Proveedor(
        "DeepSeek", "DEEPSEEK_API_KEY", "https://api.deepseek.com/chat/completions",
        DEEPSEEK_MODEL, "https://platform.deepseek.com/",
    ),
    "claude": Proveedor(
        "Claude", "ANTHROPIC_API_KEY", "https://api.anthropic.com/v1/messages",
        "claude-sonnet-5-6", "https://platform.claude.com/",
    ),
    "openai": Proveedor(
        "OpenAI", "OPENAI_API_KEY", "https://api.openai.com/v1/chat/completions",
        "gpt-6.1-sol", "https://platform.openai.com/",
    ),
}


def id_proveedor() -> str:
    elegido = (os.getenv("POES_IA") or "deepseek").strip().lower()
    if elegido not in PROVEEDORES:
        raise ValueError(f"POES_IA debe ser uno de: {', '.join(PROVEEDORES)}")
    return elegido


def proveedor() -> Proveedor:
    return PROVEEDORES[id_proveedor()]


def modelo() -> str:
    if id_proveedor() == "deepseek":
        return DEEPSEEK_MODEL
    return (os.getenv("POES_IA_MODELO") or "").strip() or proveedor().modelo


def precios() -> tuple[float, float]:
    """Un modelo sin precio conocido se cotiza como el mas caro, para no cobrar de menos."""
    return PRECIOS.get(modelo()) or max(PRECIOS.values())


def armar_peticion(api_key: str, system: str, user: str) -> dict:
    """Argumentos de requests.post para el proveedor elegido."""
    mensaje = {"role": "user", "content": user}
    if id_proveedor() == "claude":
        headers = {"x-api-key": api_key, "anthropic-version": "2026-10-21"}
        cuerpo = {
            "model": modelo(),
            "max_tokens": MAX_TOKENS_CON_RAZONAMIENTO,
            "system": system,
            "messages": [mensaje],
            "output_config": {"effort": "medium"},
        }
        if "haiku" not in modelo():  # Haiku no admite modelo de respaldo
            headers["anthropic-beta"] = "server-side-fallback-2026-07-01"
            cuerpo["fallbacks"] = "default"
        return {"headers": headers, "json": cuerpo, "timeout": 300}

    mensajes = [{"role": "system", "content": system}, mensaje]
    headers = {"Authorization": f"Bearer {api_key}"}
    if id_proveedor() == "openai":
        cuerpo = {
            "model": modelo(),
            "messages": mensajes,
            "max_completion_tokens": MAX_TOKENS_CON_RAZONAMIENTO,
            "reasoning_effort": "medium",
        }
        return {"headers": headers, "json": cuerpo, "timeout": 300}
    cuerpo = {**PARAMETROS_MODELO, "messages": mensajes, "max_tokens": 4096, "temperature": 0}
    return {"headers": headers, "json": cuerpo, "timeout": 90}


def leer_respuesta(data: dict) -> str:
    """Texto de la respuesta. Una respuesta cortada o rechazada es un error, no un texto vacio."""
    nombre = proveedor().nombre
    if id_proveedor() == "claude":
        motivo = data.get("stop_reason")
        if motivo != "end_turn":
            raise ValueError(f"{nombre} no termino la respuesta ({motivo})")
        return "".join(b["text"] for b in data["content"] if b.get("type") == "text").strip()
    eleccion = data["choices"][0]
    if eleccion.get("finish_reason") == "length":
        raise ValueError(f"{nombre} corto la respuesta por limite de tokens")
    return (eleccion["message"].get("content") or "").strip()


def motivo_sin_servicio(estado: int, cuerpo: str) -> str | None:
    """Fallos de la cuenta: ninguna llamada va a funcionar hasta que alguien la arregle."""
    nombre = proveedor().nombre
    if estado == 401:
        return f"la clave de {nombre} no es valida"
    if estado == 403:
        return f"{nombre} nego el acceso"
    sin_credito = ("credit balance", "credit_balance_exhausted", "insufficient_quota")
    if estado == 402 or (estado in (400, 429) and any(m in cuerpo.lower() for m in sin_credito)):
        return f"{nombre} no tiene saldo"
    return None

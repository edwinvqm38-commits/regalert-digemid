"""Obtiene el PDF de una alerta sin pedirselo a DIGEMID mas de una vez.

DIGEMID corta tras unas 20 descargas seguidas (429 con espera de 10 minutos, y
luego 403). Por eso el PDF se baja una sola vez, al respaldarlo en Storage, y
los demas pasos leen esa copia.
"""
import logging
import time
from pathlib import Path

import requests

logger = logging.getLogger(__name__)

BUCKET = "digemid-documentos"
MAX_INTENTOS = 3
# Una espera mas larga se come el tiempo de la corrida: sigue la proxima.
ESPERA_MAXIMA_SEGUNDOS = 60


class DescargasLimitadas(RuntimeError):
    """DIGEMID pidio parar: insistir con el resto del lote solo alarga el bloqueo."""


def descargar_de_digemid(file_url: str, agente: str) -> bytes:
    for intento in range(1, MAX_INTENTOS + 1):
        respuesta = requests.get(file_url, timeout=90, headers={"User-Agent": agente})
        if respuesta.status_code == 403:
            raise DescargasLimitadas(f"DIGEMID rechazo la descarga (403): {file_url}")
        if respuesta.status_code != 429:
            respuesta.raise_for_status()
            return respuesta.content
        try:
            espera = float(respuesta.headers.get("Retry-After", 10 * intento))
        except ValueError:  # tambien puede venir como fecha
            espera = ESPERA_MAXIMA_SEGUNDOS + 1
        if espera > ESPERA_MAXIMA_SEGUNDOS or intento == MAX_INTENTOS:
            raise DescargasLimitadas(f"DIGEMID pidio esperar {espera:.0f}s (429): {file_url}")
        logger.warning("429 al descargar %s (intento %s/%s). Esperando %.1fs.", file_url, intento, MAX_INTENTOS, espera)
        time.sleep(espera)
    raise AssertionError("inalcanzable")


def leer_de_storage(supabase, ruta: str) -> bytes:
    contenido = supabase.storage.from_(BUCKET).download(ruta)
    if not contenido.startswith(b"%PDF"):
        raise ValueError(f"{ruta} no es un PDF en Storage")
    return contenido


def obtener_pdf(supabase, documento: dict, destino: Path, agente: str) -> Path:
    """Copia de Storage si existe; si no, DIGEMID."""
    ruta = documento.get("file_storage_path")
    contenido = leer_de_storage(supabase, ruta) if ruta else descargar_de_digemid(documento["file_url"], agente)
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_bytes(contenido)
    return destino


def documentos_sin_paginas(supabase, documentos: list[dict], tabla: str, limite: int) -> list[dict]:
    """Los primeros `limite` documentos sin filas en `tabla`.

    El limite va despues de descartar los ya procesados; aplicado antes, una
    alerta fuera de las mas recientes no se procesaria nunca. Se consulta por
    grupos porque la API devuelve como maximo 1000 filas.
    """
    pendientes: list[dict] = []
    for i in range(0, len(documentos), 20):
        grupo = documentos[i:i + 20]
        filas = (
            supabase.table(tabla).select("document_id")
            .in_("document_id", [d["id"] for d in grupo]).execute()
        ).data or []
        hechos = {f["document_id"] for f in filas}
        pendientes += [d for d in grupo if d["id"] not in hechos]
        if len(pendientes) >= limite:
            break
    return pendientes[:limite]

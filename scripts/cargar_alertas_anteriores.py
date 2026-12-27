"""Registra alertas DIGEMID anteriores al monitoreo, por numero y anio.

El listado de DIGEMID solo muestra las ultimas, asi que cada alerta se busca en
su pagina de detalle. Se guardan como ya notificadas: son historicas y el
monitor avisaria de ellas a los usuarios como si fueran nuevas. El resto del
proceso (respaldo, texto, productos y Drive) lo hace el monitor con sus
pendientes.
"""

import argparse
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from agents.agent_detail import DetailAgent  # noqa: E402
from agents.agent_register import RegisterAgent  # noqa: E402
from agents.agent_utils import extract_alert_number, slug_from_url  # noqa: E402

logger = logging.getLogger(__name__)

BASE = "https://www.digemid.minsa.gob.pe/webDigemid/alertas-modificaciones"
DELAY_SEGUNDOS = 3
ESPERA_LIMITE_SEGUNDOS = 30


def paginas_posibles(numero: int, anio: int) -> list[str]:
    formas = dict.fromkeys([f"{numero:02d}", str(numero)])
    return [f"{BASE}/{anio}/alerta-digemid-no-{forma}-{anio}/" for forma in formas]


def buscar_detalle(agente: DetailAgent, numero: int, anio: int) -> dict | None:
    """Detalle de la alerta, o None si DIGEMID no tiene su pagina."""
    for url in paginas_posibles(numero, anio):
        for intento in range(3):
            try:
                return {**agente.extract(url), "detail_url": url}
            except requests.HTTPError as error:
                estado = error.response.status_code if error.response is not None else None
                if estado == 404:
                    break
                if estado not in (403, 429, 502, 503, 504) or intento == 2:
                    raise
                time.sleep(ESPERA_LIMITE_SEGUNDOS)
    return None


def documento(numero: int, anio: int, detalle: dict) -> dict:
    """Fila de digemid_documentos; falla si el detalle no es de esa alerta."""
    clave = f"{numero}-{anio}"
    if extract_alert_number(detalle.get("title")) not in (None, clave):
        raise ValueError(f"{clave}: la pagina es de otra alerta ({detalle['title']})")
    if not detalle.get("file_url") or not detalle.get("published_date"):
        raise ValueError(f"{clave}: la pagina no trae PDF o fecha")
    ahora = datetime.now(timezone.utc).isoformat()
    return {
        "source_type": "alerta",
        "source_section": "alertas-modificaciones",
        "source_site": "DIGEMID",
        "document_key": clave,
        "title": detalle.get("title") or f"ALERTA Nº {numero:02d}-{anio}",
        "document_slug": slug_from_url(detalle["detail_url"]),
        "detail_url": detalle["detail_url"],
        "url_canonica": detalle["detail_url"],
        "file_url": detalle["file_url"],
        "file_name": detalle["file_name"],
        "file_ext": "pdf",
        "mime_type": "application/pdf",
        "has_file": True,
        "published_date": detalle["published_date"],
        "published_date_display": detalle["published_date_display"],
        "process_status": "metadata_enriched",
        "process_message": "Alerta anterior al monitoreo, cargada por numero",
        "notified_at": ahora,
        "raw": {"source": "cargar_alertas_anteriores", "scraped_at": ahora, "detail_enrichment": detalle["raw"]},
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--anio", type=int, required=True)
    parser.add_argument("--desde", type=int, required=True)
    parser.add_argument("--hasta", type=int, required=True)
    parser.add_argument("--apply", action="store_true", help="Sin esto solo muestra lo que cargaria.")
    args = parser.parse_args()
    load_dotenv()

    registro = RegisterAgent()
    numeros = range(args.desde, args.hasta + 1)
    nuevas = registro.filter_new_documents([{"document_key": f"{n}-{args.anio}"} for n in numeros])
    agente = DetailAgent()
    cargadas, sin_pagina, errores = 0, [], []
    for doc in nuevas:
        clave = doc["document_key"]
        numero = int(clave.split("-")[0])
        try:
            detalle = buscar_detalle(agente, numero, args.anio)
            if detalle is None:
                sin_pagina.append(clave)
                continue
            fila = documento(numero, args.anio, detalle)
            if args.apply:
                registro.supabase.table(registro.table_name).insert(fila).execute()
            cargadas += 1
            logger.info("%s | %s | %s | %s", clave, fila["published_date"], fila["file_name"], fila["title"][:90])
        except Exception as error:
            errores.append(clave)
            logger.error("%s: %s", clave, error)
        time.sleep(DELAY_SEGUNDOS)
    logger.info("%s: %s | sin pagina: %s | con error: %s",
                "Cargadas" if args.apply else "Se cargarian", cargadas, sin_pagina, errores)
    return 1 if errores else 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(name)s - %(message)s")
    raise SystemExit(main())

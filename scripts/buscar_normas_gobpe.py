"""Busca normas en el portal oficial gob.pe y lista sus PDF.

Solo lectura: no escribe en Supabase ni en Drive. Sirve para reemplazar
enlaces rotos de DIGEMID por la copia que publica gob.pe. Cada resultado se
muestra con el nombre de la ficha para que se confirme la identidad antes de
cargar nada.
"""

import argparse
import logging
import re
import sys
import time
from pathlib import Path
from urllib.parse import quote

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from diagnosticar_pdf_normas import enlaces_pdf_de_ficha  # noqa: E402

logger = logging.getLogger(__name__)

BASE = "https://www.gob.pe"
AGENTE = {"User-Agent": "RegAlert-NormativaBuscador/1.0", "Accept-Language": "es-PE,es"}
DELAY_SEGUNDOS = 1.5
MAX_FICHAS = 10


def fichas_que_coinciden(contenido: str, numero: str) -> list[str]:
    """Fichas cuyo nombre trae el numero exacto (con o sin ceros a la izquierda)."""
    partes = re.fullmatch(r"0*(\d+)(?:-(\d{4}))?(?:-(.+))?", numero.strip().lower().replace("/", "-"))
    if not partes:
        return []
    patron = rf"0*{partes[1]}"
    if partes[2]:
        patron += rf"-{partes[2]}"
    if partes[3]:
        patron += rf"-{re.escape(partes[3])}"
    rutas = re.findall(r"/institucion/[a-z0-9-]+/normas-legales/\d+-[a-z0-9-]+", contenido.lower())
    propias = [r for r in rutas if re.fullmatch(rf".*/\d+-(?:[a-z-]+-)?{patron}(?:-.*)?", r)]
    return list(dict.fromkeys(propias))


def buscar(numero: str, institucion: str) -> None:
    respuesta = requests.get(f"{BASE}/institucion/{institucion}/normas-legales?filter%5Bterms%5D={quote(numero)}", headers=AGENTE, timeout=60)
    if not respuesta.ok:
        logger.info("%s -> HTTP %s", numero, respuesta.status_code)
        return
    fichas = fichas_que_coinciden(respuesta.text, numero)
    total = len(set(re.findall(r"/normas-legales/\d+-", respuesta.text)))
    logger.info("%s -> %s fichas coinciden de %s", numero, len(fichas), total)
    for ficha in fichas[:MAX_FICHAS]:
        time.sleep(DELAY_SEGUNDOS)
        detalle = requests.get(f"{BASE}{ficha}", headers=AGENTE, timeout=60)
        enlaces = [e for e in enlaces_pdf_de_ficha(detalle.text) if "/preview_" not in e]
        logger.info("  %s | HTTP %s", ficha, detalle.status_code)
        for enlace in enlaces:
            logger.info("    %s", enlace)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--numeros", required=True, help="Ej. 016-2001-SA,720-2012-MINSA")
    parser.add_argument("--institucion", default="minsa", help="La de los numeros sin prefijo (pcm:033-2005-PCM)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(name)s - %(message)s")
    for numero in filter(None, (n.strip() for n in args.numeros.split(","))):
        try:
            institucion, _, limpio = numero.rpartition(":")
            buscar(limpio, institucion or args.institucion)
        except requests.RequestException as error:
            logger.warning("%s: %s", numero, error)
        time.sleep(DELAY_SEGUNDOS)


if __name__ == "__main__":
    main()

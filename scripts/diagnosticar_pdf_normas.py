"""Muestra que PDF ofrece la pagina oficial de cada norma y que dice adentro.

Solo lectura: no escribe en Supabase ni en Drive. Sirve para que una persona
decida los casos que crawl_normativa_pdf_urls.py deja sin asignar, porque el
PDF es una imagen escaneada y no trae un encabezado legible.
"""

import argparse
import html
import logging
import re
import sys
import time
from pathlib import Path

import fitz
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from crawl_normativa_pdf_urls import (  # noqa: E402
    BROWSER_HEADERS,
    NORMAS_TABLE,
    candidatos_de_pdf,
    fetch_html,
    get_supabase,
    load_env,
)

logger = logging.getLogger(__name__)

DELAY_SEGUNDOS = 2.0
CARACTERES_POR_PAGINA = 700


def texto_de_pagina(pagina, minimo: int = 200) -> tuple[str, str]:
    """Texto embebido, o el del OCR cuando la pagina es una imagen."""
    texto = " ".join((pagina.get_text("text") or "").split())
    if len(texto) >= minimo:
        return texto, "embebido"
    import pytesseract
    from PIL import Image

    pix = pagina.get_pixmap(dpi=300, colorspace=fitz.csGRAY)
    imagen = Image.frombytes("L", (pix.width, pix.height), pix.samples)
    return " ".join(pytesseract.image_to_string(imagen, lang="spa").split()), "ocr"


def enlaces_pdf_de_ficha(contenido: str) -> list[str]:
    """Enlaces absolutos a PDF que publica una ficha, sin repetir."""
    enlaces = re.findall(r'https?://[^\s"\'<>]+\.pdf[^\s"\'<>]*', html.unescape(contenido))
    return list(dict.fromkeys(enlaces))


def describir_pdf(url: str, paginas: int) -> None:
    respuesta = requests.get(url, timeout=90, headers=BROWSER_HEADERS)
    if not respuesta.ok:
        logger.info("  %s -> HTTP %s", url, respuesta.status_code)
        return
    if "html" in respuesta.headers.get("Content-Type", "").lower():
        # Ficha oficial (por ejemplo gob.pe): se listan sus PDF, sin abrirlos.
        enlaces = enlaces_pdf_de_ficha(respuesta.text)
        logger.info("  %s -> ficha HTML, %s PDF", respuesta.url, len(enlaces))
        for enlace in enlaces:
            logger.info("    %s", enlace)
        return
    with fitz.open(stream=respuesta.content, filetype="pdf") as doc:
        logger.info("  %s -> %s paginas", url, doc.page_count)
        for indice in range(min(paginas, doc.page_count)):
            texto, origen = texto_de_pagina(doc[indice])
            logger.info("    p.%s (%s): %s", indice + 1, origen, texto[:CARACTERES_POR_PAGINA])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--document-keys", default="", help="Normas separadas por coma.")
    parser.add_argument("--urls", default="", help="PDF directos separados por coma.")
    parser.add_argument("--paginas", type=int, default=2)
    args = parser.parse_args()

    claves = [c.strip() for c in args.document_keys.split(",") if c.strip()]
    urls = [u.strip() for u in args.urls.split(",") if u.strip()]
    if claves:
        load_env()
        filas = (
            get_supabase().table(NORMAS_TABLE)
            .select("document_key, titulo, source_url")
            .in_("document_key", claves).execute().data or []
        )
        for clave in sorted(set(claves) - {f["document_key"] for f in filas}):
            logger.warning("%s no existe en %s", clave, NORMAS_TABLE)
        for fila in filas:
            logger.info("== %s | %s", fila["document_key"], fila.get("source_url"))
            html = fetch_html(fila["source_url"]) if fila.get("source_url") else None
            candidatos = candidatos_de_pdf(html, fila["source_url"])[0] if html else []
            if not candidatos:
                logger.info("  sin PDF en la pagina oficial")
            for url, enlace in candidatos:
                logger.info("  enlace: %s", enlace)
                try:
                    describir_pdf(url, args.paginas)
                except Exception as error:  # un PDF roto no detiene a los demas
                    logger.warning("  %s: %s", url, error)
                time.sleep(DELAY_SEGUNDOS)
    for url in urls:
        try:
            describir_pdf(url, args.paginas)
        except Exception as error:
            logger.warning("  %s: %s", url, error)
        time.sleep(DELAY_SEGUNDOS)


if __name__ == "__main__":
    main()

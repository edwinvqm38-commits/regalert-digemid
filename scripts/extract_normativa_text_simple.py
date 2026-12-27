"""Extrae texto de PDFs de normativa DIGEMID directo desde digemid.minsa.gob.pe
(sin Google Drive) y lo guarda en digemid_norma_paginas con alta fidelidad.

Usa agents.pdf_extract (PyMuPDF -> pdfplumber -> OCR) y guarda un puntaje de
calidad por página para poder marcar transcripciones de baja confiabilidad.
Al terminar, envía un resumen de progreso al Telegram del administrador.

Solo procesa normas con pdf_url directo. Las normas sin pdf_url requieren un
rastreo previo de su página oficial (script aparte).
"""

import argparse
import logging
import os
import re
import sys
import time
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

import fitz
import requests
from dotenv import load_dotenv
from supabase import create_client

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from agents.pdf_extract import extract_pdf, quality_score, tablas_a_markdown

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)

PAGE_TABLE = "digemid_norma_paginas"
NORMAS_TABLE = "digemid_normas"
ASSET_TABLE = "digemid_norma_assets"
STORAGE_BUCKET = "digemid-documentos"
DELAY_BETWEEN_DESCARGAS_SEGUNDOS = 4.0
MAX_REINTENTOS_429 = 3
UMBRAL_BAJA_CALIDAD = 0.5
PENDING_STATUSES = ("inventory_imported",)
RETRYABLE_ERROR_STATUSES = ("text_extraction_error", "pdf_download_error")


class PdfDownloadError(Exception):
    def __init__(self, url: str, status_code: int | None, content_type: str | None, message: str):
        super().__init__(message)
        self.url = url
        self.status_code = status_code
        self.content_type = content_type


def load_env():
    load_dotenv()
    load_dotenv(Path.cwd().parent / ".env", override=False)


def get_supabase():
    url = os.getenv("SUPABASE_URL")
    key = os.getenv("SUPABASE_SERVICE_ROLE_KEY")
    if not url or not key:
        raise ValueError("Faltan SUPABASE_URL o SUPABASE_SERVICE_ROLE_KEY")
    return create_client(url, key)


def contar_universo(supabase) -> tuple[int, int]:
    """Devuelve (total de normas, normas completadas con exito). Se cuenta
    por process_status (no trayendo todas las filas de digemid_norma_paginas
    y contando norma_id distintos): esa alternativa trae UNA FILA POR PAGINA
    de TODA la tabla sin paginar, y se trunca silenciosamente si el total de
    paginas supera el limite de filas de PostgREST, subestimando el avance
    real a medida que crece la base."""
    total = supabase.table(NORMAS_TABLE).select("id", count="exact", head=True).execute()
    con_texto = (
        supabase.table(NORMAS_TABLE)
        .select("id", count="exact", head=True)
        .in_("process_status", ["text_extracted", "text_extracted_baja_calidad"])
        .execute()
    )
    return (total.count or 0), (con_texto.count or 0)


def get_pending_normas(
    supabase,
    limit: int,
    document_key: str | None = None,
    document_keys: list[str] | None = None,
    retry_errors: bool = False,
) -> list[dict]:
    query = (
        supabase.table(NORMAS_TABLE)
        .select("id, document_key, pdf_url, file_name, file_storage_path, titulo, process_status, raw")
        .not_.is_("pdf_url", "null")
        .neq("pdf_url", "")
    )
    if document_keys:
        response = query.in_("document_key", document_keys).execute()
        # Con document_keys explicitos reprocesamos aunque ya tengan paginas
        # (ej. backfill de normas con tablas detectadas antes de que
        # extract_page() empezara a convertirlas a Markdown).
        return response.data or []
    if document_key:
        response = query.eq("document_key", document_key).limit(limit).execute()
        # Con un document_key explícito reprocesamos aunque ya tenga páginas.
        return response.data or []

    # "Pendiente" se determina por process_status, NO por si la norma ya
    # tiene alguna fila en digemid_norma_paginas. write_pages() inserta
    # pagina por pagina (no es una transaccion), asi que una norma puede
    # haber fallado a mitad de camino con solo algunas paginas escritas.
    # Las filas en error NO se reintentan en corridas programadas normales:
    # si el pdf_url esta roto, el lote queda atrapado en las mismas normas
    # cada hora y no avanza. Se reintentan solo con --retry-errors o
    # --document-key explicito.
    #
    # Antes esto se resolvia consultando que norma_id ya aparecen en
    # digemid_norma_paginas, pero esa consulta trae UNA FILA POR PAGINA (no
    # por norma) y puede truncarse silenciosamente si el total de paginas ya
    # guardadas supera el limite de filas de PostgREST — con normas de 100+
    # paginas eso pasa rapido, y una norma completa terminaba pareciendo
    # "pendiente" (reintentando y chocando con la pagina 1 ya existente).
    #
    # OJO: el limite se aplica DESPUES del filtro, no antes, para no quedar
    # atascado en las normas mas nuevas (order by anio desc) si esas ya
    # estan listas mientras quedan cientos mas antiguas sin procesar.
    statuses = list(PENDING_STATUSES)
    if retry_errors:
        statuses.extend(RETRYABLE_ERROR_STATUSES)

    status_filters = ["process_status.is.null"]
    status_filters.extend(f"process_status.eq.{status}" for status in statuses)
    response = (
        query
        .or_(",".join(status_filters))
        .order("anio", desc=True)
        .execute()
    )
    normas = response.data or []
    return normas[:limit]


def sanitize_file_name(document_key: str, file_name: str | None) -> str:
    base = file_name or f"{document_key}.pdf"
    safe = base.replace("/", "-").replace("\\", "-").strip()
    if not safe.lower().endswith(".pdf"):
        safe = f"{safe}.pdf"
    return safe


def download_pdf(url: str, local_path: Path) -> Path:
    local_path.parent.mkdir(parents=True, exist_ok=True)
    logger.info("Descargando PDF normativo: %s", url)

    for intento in range(1, MAX_REINTENTOS_429 + 1):
        response = requests.get(
            url,
            timeout=120,
            headers={"User-Agent": "RegAlert-DIGEMID-NormativaText/1.0"},
        )
        if response.status_code == 429 and intento < MAX_REINTENTOS_429:
            espera = float(response.headers.get("Retry-After", 10 * intento))
            logger.warning("429 en %s (intento %s). Espero %.1fs.", url, intento, espera)
            time.sleep(espera)
            continue
        content_type = response.headers.get("Content-Type", "")
        try:
            response.raise_for_status()
        except requests.HTTPError as exc:
            raise PdfDownloadError(
                url=url,
                status_code=response.status_code,
                content_type=content_type,
                message=f"Descarga PDF fallida: HTTP {response.status_code} en {url}",
            ) from exc

        if not response.content.startswith(b"%PDF"):
            raise PdfDownloadError(
                url=url,
                status_code=response.status_code,
                content_type=content_type,
                message=(
                    "Descarga invalida: la respuesta no parece un PDF "
                    f"(content-type={content_type or 'sin content-type'}) en {url}"
                ),
            )

        local_path.write_bytes(response.content)
        return local_path

    raise RuntimeError(f"No se pudo descargar {url} tras {MAX_REINTENTOS_429} intentos (429)")


def anexar_pdfs(local_path: Path, urls: list[str]) -> None:
    """Agrega al final del PDF los otros PDF oficiales de la misma norma.

    DIGEMID publica algunas normas en dos archivos (anexo y resolucion). Van al
    final para que las paginas ya guardadas y revisadas conserven su numero.
    """
    with fitz.open(local_path) as completo:
        for indice, url in enumerate(urls, start=1):
            parte = local_path.with_name(f"{local_path.stem}.adicional{indice}.pdf")
            download_pdf(url, parte)
            with fitz.open(parte) as documento:
                completo.insert_pdf(documento)
        contenido = completo.tobytes()
    local_path.write_bytes(contenido)


def recortar_paginas(local_path: Path, rango: str) -> None:
    """Deja solo las paginas "desde-hasta" (desde 1) del PDF.

    Una gaceta puede traer varias normas: guardar las ajenas haria que el bot
    las citara como si fueran de esta.
    """
    desde, hasta = (int(valor) for valor in rango.split("-"))
    with fitz.open(local_path) as documento:
        if not 1 <= desde <= hasta <= documento.page_count:
            raise ValueError(
                f"pdf_paginas={rango} no cabe en un PDF de {documento.page_count} paginas"
            )
        documento.select(list(range(desde - 1, hasta)))
        contenido = documento.tobytes(garbage=3)
    local_path.write_bytes(contenido)


def obtener_pdf(supabase, norma: dict, local_path: Path) -> bool:
    """Descarga el PDF oficial; si la web lo niega, usa la copia ya respaldada.

    Devuelve True si vino de la web y False si salio de nuestro Storage. Sin
    copia propia se conserva el error original de la descarga.
    """
    raw = norma.get("raw") or {}
    adicionales = raw.get("pdf_adicionales") or []
    try:
        download_pdf(norma["pdf_url"], local_path)
        if raw.get("pdf_paginas"):
            recortar_paginas(local_path, raw["pdf_paginas"])
        if adicionales:
            anexar_pdfs(local_path, adicionales)
        return True
    except PdfDownloadError as error:
        object_path = norma.get("file_storage_path")
        # La copia puede ser anterior a los adicionales: usarla dejaria la
        # norma incompleta sin que nadie lo note.
        if not object_path or adicionales:
            raise
        contenido = supabase.storage.from_(STORAGE_BUCKET).download(object_path)
        if not contenido.startswith(b"%PDF"):
            raise
        local_path.write_bytes(contenido)
        logger.warning(
            "%s: la web respondio HTTP %s; se usa la copia respaldada %s",
            norma["document_key"], error.status_code, object_path,
        )
        return False


def respaldar_pdf(supabase, object_path: str, local_path: Path) -> None:
    """Sube el PDF ya descargado a Supabase Storage como evidencia durable."""
    with local_path.open("rb") as file_obj:
        supabase.storage.from_(STORAGE_BUCKET).upload(
            object_path,
            file_obj,
            file_options={"content-type": "application/pdf", "upsert": "true"},
        )


def normalize_text(text: str) -> str:
    return unicodedata.normalize("NFC", text or "").strip()


def _fetch_legacy_pages(supabase, norma_id: str) -> list[dict]:
    assets = (
        supabase.table(ASSET_TABLE)
        .select("id")
        .eq("norma_id", norma_id)
        .eq("asset_tipo", "pdf_original")
        .execute()
        .data
        or []
    )
    if assets:
        raise ValueError(
            "La norma ya tiene pdf_original; use el escritor canónico basado en assets"
        )
    rows = (
        supabase.table(PAGE_TABLE)
        .select(
            "id, page_number, text_raw, text_normalized, quality_score, "
            "revisado_manual, extraction_method, source_asset_id, document_part, metadata"
        )
        .eq("norma_id", norma_id)
        .execute()
        .data
        or []
    )
    if any(row.get("source_asset_id") is not None for row in rows):
        raise ValueError(
            "El escritor simple solo admite corpus legacy monoasset sin source_asset_id; "
            "use extract_normativa_pdf_text_to_supabase.py"
        )
    if any(normalize_text(row.get("document_part")) for row in rows):
        raise ValueError(
            "El escritor simple no admite document_part/multiasset; "
            "use extract_normativa_pdf_text_to_supabase.py"
        )
    return rows


def _page_requires_ocr(row: dict) -> bool:
    metadata = row.get("metadata") if isinstance(row.get("metadata"), dict) else {}
    if metadata.get("verified_blank") is True:
        return False
    if row.get("extraction_method") == "pending_ocr":
        return True
    return not bool(normalize_text(row.get("text_normalized") or ""))


def _verify_legacy_persistence(supabase, norma_id: str, expected_numbers: list[int]) -> list[dict]:
    rows = _fetch_legacy_pages(supabase, norma_id)
    persisted_numbers = [
        int(row["page_number"])
        for row in rows
        if row.get("page_number") is not None
    ]
    duplicates = sorted({number for number in persisted_numbers if persisted_numbers.count(number) > 1})
    persisted_set = set(persisted_numbers)
    expected_set = set(expected_numbers)
    missing = sorted(expected_set - persisted_set)
    unexpected = sorted(persisted_set - expected_set)
    if duplicates or missing or unexpected or len(rows) != len(expected_numbers):
        raise RuntimeError(
            "Persistencia legacy no reconciliada: "
            f"faltantes={missing}, sobrantes={unexpected}, duplicadas={duplicates}"
        )
    return rows


MIN_PARECIDO_MISMA_PAGINA = 0.3
VENTAJA_DE_OTRA_PAGINA = 0.15


def _pares_de_palabras(texto: str) -> set[tuple[str, str]]:
    palabras = re.findall(r"\w+", normalize_text(texto).lower())
    return set(zip(palabras, palabras[1:]))


def _parecido(a: set, b: set) -> float:
    return len(a & b) / len(a | b) if a and b else 0.0


def paginas_movidas(guardadas: dict[int, dict], nuevas: dict[int, str]) -> set[int]:
    """Numeros cuyo texto guardado ya no es el de esa pagina del PDF.

    Se comparan pares de palabras seguidas: las listas y anexos repiten las
    mismas palabras en paginas vecinas. Una pagina esta movida si se parece
    claramente mas a otra pagina del PDF, o si no se parece a la suya. Lo
    segundo no basta en las revisadas a mano: un formulario transcrito difiere
    mucho de su OCR.
    """
    pares_nuevos = {numero: _pares_de_palabras(texto) for numero, texto in nuevas.items()}
    movidas = set()
    for numero, fila in guardadas.items():
        pares = _pares_de_palabras(fila.get("text_normalized") or fila.get("text_raw") or "")
        if numero not in pares_nuevos or not pares:
            continue
        propio = _parecido(pares, pares_nuevos[numero])
        otro = max(
            (_parecido(pares, p) for n, p in pares_nuevos.items() if n != numero), default=0.0
        )
        if otro >= max(MIN_PARECIDO_MISMA_PAGINA, propio + VENTAJA_DE_OTRA_PAGINA) or (
            propio < MIN_PARECIDO_MISMA_PAGINA and fila.get("revisado_manual") is not True
        ):
            movidas.add(numero)
    return movidas


def write_pages(supabase, norma_id: str, extracciones, pdf_unido: bool = False) -> dict:
    """Escribe páginas y devuelve estadísticas de la norma para auditoría:
    cuántas quedaron con baja calidad, cuántas usaron OCR, cuántas traen
    tablas detectadas y cuántas se marcaron con posible fórmula/notación
    técnica (estas dos últimas requieren revisión humana antes de usarse en
    consultas legales, ya que ni el texto plano ni el OCR las reconstruyen
    con fidelidad).

    Con `pdf_unido` el PDF puede tener otro orden que el ya guardado: una
    pagina solo se conserva por calidad si es la misma pagina. Si una pagina
    revisada a mano no coincide, se detiene antes de escribir."""
    stats = {
        "baja_calidad": 0,
        "ocr_usado": False,
        "con_tablas": 0,
        "tablas_estructuradas": 0,
        "tablas_requieren_revision": 0,
        "con_formula": 0,
        "con_grafico": 0,
        "paginas_baja_calidad": [],
        "insertadas": 0,
        "actualizadas": 0,
        "preservadas": 0,
        "ocr_required": False,
        "persistence_verified": False,
    }

    prepared = []
    for page in extracciones:
        if page.quality < UMBRAL_BAJA_CALIDAD:
            stats["baja_calidad"] += 1
            stats["paginas_baja_calidad"].append(page.page_number)
        if page.ocr_used:
            stats["ocr_usado"] = True
        if page.has_tables:
            stats["con_tablas"] += 1
        if page.tables:
            stats["tablas_estructuradas"] += 1
        if page.table_requires_review:
            stats["tablas_requieren_revision"] += 1
        if page.posible_formula:
            stats["con_formula"] += 1
        if page.posible_grafico:
            stats["con_grafico"] = stats.get("con_grafico", 0) + 1

        tables_markdown = tablas_a_markdown(page.tables)
        prepared.append({
            "norma_id": norma_id,
            "page_number": page.page_number,
            "text_raw": page.text,
            "text_normalized": normalize_text(page.text),
            "extraction_method": page.method,
            "ocr_used": page.ocr_used,
            "ocr_confidence": page.ocr_confidence,
            "quality_score": page.quality,
            "has_tables": page.has_tables,
            "posible_formula": page.posible_formula,
            "posible_grafico": page.posible_grafico,
            "metadata": {
                # `quality_score` se conserva por compatibilidad y describe
                # únicamente el texto. Las calidades de tabla/layout son
                # independientes y viven en metadata, sin migración SQL.
                "quality_score": page.quality,
                "text_quality_score": page.text_quality_score,
                "table_quality_score": page.table_quality_score,
                "layout_quality_score": page.layout_quality_score,
                "method": page.method,
                "source_pdf_sha256": page.source_pdf_sha256,
                "ocr_confidence": page.ocr_confidence,
                "posible_formula": page.posible_formula,
                "posible_grafico": page.posible_grafico,
                "possible_table": page.possible_table,
                "table_requires_review": page.table_requires_review,
                "tables": page.tables,
                "tables_markdown": tables_markdown or None,
                "table_diagnostics": page.table_diagnostics,
                "table_regions": page.table_region_summary,
            },
        })

    page_numbers = [int(payload["page_number"]) for payload in prepared]
    expected_numbers = list(range(1, len(prepared) + 1))
    if not prepared or page_numbers != expected_numbers:
        raise ValueError(
            "Extraccion incompleta antes de escribir: "
            f"paginas preparadas={page_numbers}"
        )

    existing_rows = _fetch_legacy_pages(supabase, norma_id)
    existing_numbers = [int(row["page_number"]) for row in existing_rows]
    if len(existing_numbers) != len(set(existing_numbers)):
        raise RuntimeError("El corpus legacy contiene page_number duplicados")
    existing_by_page = {
        int(row["page_number"]): row
        for row in existing_rows
        if row.get("id") and row.get("page_number") is not None
    }

    movidas = paginas_movidas(
        existing_by_page, {p["page_number"]: p["text_normalized"] for p in prepared}
    ) if pdf_unido else set()
    revisadas = sorted(
        n for n in movidas if existing_by_page[n].get("revisado_manual") is True
    )
    if revisadas:
        raise ValueError(
            f"El PDF unido no coincide con paginas revisadas a mano: {revisadas}"
        )

    for payload in prepared:
        existing = existing_by_page.get(payload["page_number"])
        if not existing:
            supabase.table(PAGE_TABLE).insert(payload).execute()
            stats["insertadas"] += 1
            continue

        existing_text = existing.get("text_normalized") or existing.get("text_raw") or ""
        existing_quality = existing.get("quality_score")
        if existing_quality is None and normalize_text(existing_text):
            existing_quality = quality_score(existing_text)
        candidate_text = normalize_text(payload.get("text_normalized"))
        preserve = existing.get("revisado_manual") is True or (
            normalize_text(existing_text)
            and (
                not candidate_text
                or float(existing_quality or 0.0) >= float(payload["quality_score"])
            )
        )
        if preserve and payload["page_number"] not in movidas:
            stats["preservadas"] += 1
            continue

        response = (
            supabase.table(PAGE_TABLE)
            .update(payload)
            .eq("id", existing["id"])
            .execute()
        )
        if not (response.data or []):
            raise RuntimeError(
                f"Update sin filas afectadas para pagina {payload['page_number']}"
            )
        stats["actualizadas"] += 1

    persisted = _verify_legacy_persistence(supabase, norma_id, expected_numbers)
    stats["persistence_verified"] = True
    stats["ocr_required"] = any(_page_requires_ocr(row) for row in persisted)
    return stats


def mark_norma(
    supabase,
    norma_id: str,
    status: str,
    stats: dict | None = None,
    raw: dict | None = None,
    error_info: dict | None = None,
) -> None:
    now = datetime.now(timezone.utc).isoformat()
    payload = {"process_status": status, "updated_at": now}

    if stats is not None:
        payload["ocr_required"] = stats["ocr_required"]
        payload["has_tables"] = stats["con_tablas"] > 0

    if error_info is not None:
        next_raw = dict(raw or {})
        next_raw["text_extraction_last_error"] = {
            **error_info,
            "status": status,
            "occurred_at": now,
        }
        payload["raw"] = next_raw

    supabase.table(NORMAS_TABLE).update(payload).eq("id", norma_id).execute()


def _fetch_norma_status_rows(supabase) -> list[dict]:
    page_size = 1000
    offset = 0
    rows: list[dict] = []

    while True:
        response = (
            supabase.table(NORMAS_TABLE)
            .select("id, process_status, pdf_url")
            .range(offset, offset + page_size - 1)
            .execute()
        )
        batch = response.data or []
        rows.extend(batch)
        if len(batch) < page_size:
            return rows
        offset += page_size


def contar_estado_normativa(supabase) -> dict:
    rows = _fetch_norma_status_rows(supabase)
    completados = {"text_extracted", "text_extracted_baja_calidad"}
    pendientes = set(PENDING_STATUSES)
    errores_reintento = set(RETRYABLE_ERROR_STATUSES)

    sin_texto = [row for row in rows if row.get("process_status") not in completados]
    return {
        "total": len(rows),
        "con_texto": sum(1 for row in rows if row.get("process_status") in completados),
        "pendientes_con_pdf": sum(
            1
            for row in rows
            if row.get("process_status") in pendientes and (row.get("pdf_url") or "").strip()
        ),
        "errores_con_pdf": sum(
            1
            for row in rows
            if row.get("process_status") in errores_reintento and (row.get("pdf_url") or "").strip()
        ),
        "sin_pdf_sin_texto": sum(
            1
            for row in sin_texto
            if not (row.get("pdf_url") or "").strip()
        ),
    }


def nivel_certeza_norma(promedio: float, stats: dict) -> str:
    if stats.get("baja_calidad", 0) > 0 or promedio < UMBRAL_BAJA_CALIDAD:
        return "baja"
    if (
        promedio < 0.85
        or stats.get("ocr_usado")
        or stats.get("con_tablas", 0) > 0
        or stats.get("con_formula", 0) > 0
        or stats.get("con_grafico", 0) > 0
    ):
        return "media"
    return "alta"


def get_pdf_needs_for_review(supabase, limit: int = 5) -> dict:
    broken = (
        supabase.table(NORMAS_TABLE)
        .select("document_key, titulo, source_url, pdf_url, process_status")
        .in_("process_status", ["pdf_download_error", "text_extraction_error"])
        .order("updated_at", desc=True)
        .limit(limit)
        .execute()
        .data
        or []
    )
    missing_rows = (
        supabase.table(NORMAS_TABLE)
        .select("document_key, titulo, source_url, pdf_url, process_status")
        .order("anio", desc=True)
        .execute()
        .data
        or []
    )
    missing = [
        row for row in missing_rows
        if row.get("process_status") not in ("text_extracted", "text_extracted_baja_calidad")
        and not (row.get("pdf_url") or "").strip()
    ][:limit]
    return {"broken": broken, "missing": missing}


def format_review_command(document_key: str) -> str:
    return f"<code>/normarevisar {_escapar_html(document_key)}</code>"


def _escapar_html(texto: str | None) -> str:
    return (texto or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def construir_reporte_html(document_key: str, titulo: str | None, extracciones) -> str:
    """Reporte pagina por pagina para comparar contra el PDF original: color
    por calidad, señales (OCR/formula/tabla), texto completo, y las tablas
    detectadas renderizadas como tabla HTML real (no aplanadas a texto
    corrido), ya que eso es justo lo que se pierde en la extraccion plana y
    donde mas importa la fidelidad para uso legal."""
    secciones = []

    for page in extracciones:
        if page.quality >= 0.85:
            color = "#43a047"
        elif page.quality >= 0.5:
            color = "#fbc02d"
        else:
            color = "#e53935"

        señales = []
        if page.ocr_used:
            señales.append(f"OCR (confianza {page.ocr_confidence})")
        if page.posible_formula:
            señales.append("posible fórmula/notación técnica — revisar manualmente")
        if page.tables:
            señales.append(
                f"tabla estructurada aceptada (confianza {page.table_quality_score})"
            )
        elif page.table_requires_review:
            señales.append(
                "posible tabla — estructura rechazada; conservar texto y revisar"
            )
        if page.posible_grafico:
            señales.append("posible gráfico/imagen — revisar manualmente (no se interpreta el contenido)")
        señales_html = " · ".join(_escapar_html(s) for s in señales) if señales else "—"

        tablas_html = ""
        for tabla in (page.tables or []):
            filas_html = "".join(
                "<tr>" + "".join(f"<td>{_escapar_html(str(celda) if celda is not None else '')}</td>" for celda in fila) + "</tr>"
                for fila in tabla
            )
            tablas_html += f'<table class="tabla-detectada">{filas_html}</table>'

        secciones.append(f"""
        <section style="border-left: 6px solid {color}; padding-left: 1rem; margin-bottom: 1.5rem;">
          <h3>Página {page.page_number} — calidad de texto {page.quality} ({_escapar_html(page.method)})</h3>
          <p><b>Señales:</b> {señales_html}</p>
          <pre>{_escapar_html(page.text)}</pre>
          {tablas_html}
        </section>""")

    return f"""<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Extracción — {_escapar_html(document_key)}</title>
<style>
  body {{ font-family: system-ui, sans-serif; margin: 2rem; color: #1a1a1a; max-width: 900px; }}
  pre {{ white-space: pre-wrap; word-break: break-word; background: #fafafa; padding: 0.75rem; border-radius: 6px; }}
  table.tabla-detectada {{ border-collapse: collapse; margin: 0.5rem 0; }}
  table.tabla-detectada td {{ border: 1px solid #999; padding: 0.3rem 0.5rem; font-size: 0.85rem; }}
  .nota {{ background: #e3f2fd; border: 1px solid #90caf9; padding: 0.75rem; border-radius: 6px; margin-bottom: 1.5rem; }}
</style>
</head>
<body>
  <h1>{_escapar_html(document_key)}</h1>
  <p>{_escapar_html(titulo)}</p>
  <div class="nota">
    Compara este texto con el PDF adjunto en el mismo mensaje de Telegram.
    Borde verde = calidad alta, amarillo = revisar con cuidado, rojo = baja
    confiabilidad. Usa <code>/normarevisar {_escapar_html(document_key)}</code>
    en Telegram si necesitas corregir alguna página directamente.
  </div>
  {''.join(secciones)}
</body>
</html>"""


def enviar_reporte_extraccion_telegram(document_key: str, html: str, pdf_path: Path) -> None:
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_ADMIN_CHAT_ID") or os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        logger.info("Sin TELEGRAM_BOT_TOKEN o chat_id: no se envía el reporte de extracción.")
        return

    response_html = requests.post(
        f"https://api.telegram.org/bot{token}/sendDocument",
        data={
            "chat_id": chat_id,
            "caption": f"🔍 Reporte de extracción — {document_key} (revisar tablas/fórmulas/baja calidad vs. el PDF)",
        },
        files={"document": (f"reporte_{document_key}.html", html.encode("utf-8"), "text/html")},
        timeout=30,
    )
    response_html.raise_for_status()

    with pdf_path.open("rb") as file_obj:
        response_pdf = requests.post(
            f"https://api.telegram.org/bot{token}/sendDocument",
            data={"chat_id": chat_id, "caption": f"📄 PDF original — {document_key}"},
            files={"document": (pdf_path.name, file_obj, "application/pdf")},
            timeout=60,
        )
    response_pdf.raise_for_status()

    logger.info("Reporte de extracción y PDF de %s enviados por Telegram.", document_key)


def enviar_progreso_telegram(
    total: int,
    con_texto: int,
    procesadas_ahora: int,
    errores_ahora: int,
    normas_baja: int,
    pendientes_con_pdf: int = 0,
    errores_con_pdf: int = 0,
    sin_pdf_sin_texto: int = 0,
    normas_con_tablas: int = 0,
    normas_con_tablas_aceptadas: int = 0,
    normas_con_tablas_pendientes: int = 0,
    normas_con_formula: int = 0,
    normas_con_grafico: int = 0,
    processed_summaries: list[dict] | None = None,
    pdf_needs: dict | None = None,
) -> None:
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_ADMIN_CHAT_ID") or os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        logger.info("Sin TELEGRAM_BOT_TOKEN o chat_id: no se envía progreso.")
        return

    lines = [
        "📚 <b>Progreso normativa DIGEMID</b>",
        "",
        f"Total de normas/reglamentos: <b>{total}</b>",
        f"Con texto extraído: <b>{con_texto}/{total}</b>",
        f"Procesadas en esta corrida: <b>{procesadas_ahora}</b>",
        f"Errores en esta corrida: <b>{errores_ahora}</b>",
    ]

    if pendientes_con_pdf:
        lines.append(f"Pendientes listos con PDF: <b>{pendientes_con_pdf}</b>")
    if errores_con_pdf:
        lines.append(f"Con error previo y PDF: <b>{errores_con_pdf}</b> (no se reintentan en automático)")
    if sin_pdf_sin_texto:
        lines.append(f"Sin PDF directo todavía: <b>{sin_pdf_sin_texto}</b>")

    if normas_baja:
        lines.append(f"⚠️ Con baja confiabilidad: <b>{normas_baja}</b> (revisar antes de confiar en consultas)")
    else:
        lines.append("✅ Sin páginas de baja confiabilidad en esta corrida.")

    if normas_con_tablas:
        lines.append(f"📊 Con indicios de tabla detectados: <b>{normas_con_tablas}</b>")
        lines.append(f"✅ Con estructuras aceptadas automáticamente: <b>{normas_con_tablas_aceptadas}</b>")
        lines.append(f"⚠️ Con regiones de tabla pendientes de revisión: <b>{normas_con_tablas_pendientes}</b>")
    if normas_con_formula:
        lines.append(f"🧮 Con posible fórmula/notación técnica: <b>{normas_con_formula}</b> (requieren revisión manual)")
    if normas_con_grafico:
        lines.append(f"🖼️ Con posible gráfico/imagen: <b>{normas_con_grafico}</b> (no se interpreta el contenido, requieren revisión manual)")

    summaries = processed_summaries or []
    if summaries:
        certeza_counts = {"alta": 0, "media": 0, "baja": 0}
        for item in summaries:
            certeza_counts[item["certeza"]] = certeza_counts.get(item["certeza"], 0) + 1
        lines.extend([
            "",
            "Nivel de certeza en esta corrida:",
            f"Alta: <b>{certeza_counts.get('alta', 0)}</b> | Media: <b>{certeza_counts.get('media', 0)}</b> | Baja: <b>{certeza_counts.get('baja', 0)}</b>",
        ])

        revisar = [
            item for item in summaries
            if item["certeza"] != "alta" or item.get("baja_calidad", 0) > 0
        ][:5]
        if revisar:
            lines.append("")
            lines.append("Revisar/confirmar transcripción:")
            for item in revisar:
                paginas = item.get("paginas_baja_calidad") or []
                paginas_txt = f" págs. {paginas[:8]}" if paginas else ""
                lines.append(
                    f"- {_escapar_html(item['document_key'])}: certeza <b>{item['certeza']}</b>, "
                    f"calidad prom. <b>{item['promedio']:.2f}</b>{_escapar_html(paginas_txt)} → "
                    f"{format_review_command(item['document_key'])}"
                )

    if pdf_needs:
        broken = (pdf_needs.get("broken") or [])[:3]
        missing = (pdf_needs.get("missing") or [])[:3]
        if broken or missing:
            lines.append("")
            lines.append("PDFs por confirmar/subir:")
        for row in broken:
            lines.append(
                f"- URL rota: <b>{_escapar_html(row.get('document_key'))}</b> "
                f"({_escapar_html((row.get('titulo') or '')[:60])})"
            )
        for row in missing:
            lines.append(
                f"- Sin PDF: <b>{_escapar_html(row.get('document_key'))}</b> "
                f"({_escapar_html((row.get('titulo') or '')[:60])})"
            )

    try:
        requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": "\n".join(lines), "parse_mode": "HTML"},
            timeout=20,
        )
    except Exception:
        logger.exception("No se pudo enviar el progreso a Telegram.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--document-key", default=None,
                        help="Reprocesar SOLO esta norma legacy monoasset sin borrar páginas.")
    parser.add_argument(
        "--document-keys",
        default=None,
        help="Reprocesar varias normas en una sola corrida (document_key separados por coma). "
             "Para backfills, ej. normas con has_tables=true procesadas antes de un cambio en la extracción.",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--no-telegram", action="store_true")
    parser.add_argument(
        "--retry-errors",
        action="store_true",
        help="Reintentar normas en text_extraction_error/pdf_download_error. Usar manualmente, no en schedule.",
    )
    args = parser.parse_args()

    load_env()
    supabase = get_supabase()

    estado_antes = contar_estado_normativa(supabase)
    total_universo = estado_antes["total"]
    con_texto_antes = estado_antes["con_texto"]
    document_keys = (
        [key.strip() for key in args.document_keys.split(",") if key.strip()]
        if args.document_keys
        else None
    )
    normas = get_pending_normas(
        supabase,
        args.limit,
        args.document_key,
        document_keys=document_keys,
        retry_errors=args.retry_errors,
    )
    logger.info(
        (
            "Universo: %s normas | con texto: %s | pendientes con pdf_url: %s | "
            "errores con pdf: %s | sin pdf sin texto: %s | lote: %s | retry_errors=%s"
        ),
        total_universo,
        con_texto_antes,
        estado_antes["pendientes_con_pdf"],
        estado_antes["errores_con_pdf"],
        estado_antes["sin_pdf_sin_texto"],
        len(normas),
        args.retry_errors,
    )

    procesadas = 0
    errores = 0
    normas_baja_calidad = 0
    normas_con_tablas = 0
    normas_con_tablas_aceptadas = 0
    normas_con_tablas_pendientes = 0
    normas_con_formula = 0
    normas_con_grafico = 0
    processed_summaries: list[dict] = []
    temp_dir = Path("tmp") / "normativa_text"

    for index, norma in enumerate(normas):
        if index > 0:
            time.sleep(DELAY_BETWEEN_DESCARGAS_SEGUNDOS)

        document_key = norma["document_key"]
        pdf_url = norma["pdf_url"]
        file_name = sanitize_file_name(document_key, norma.get("file_name"))

        try:
            local_path = temp_dir / file_name
            desde_web = obtener_pdf(supabase, norma, local_path)

            # Extraer y validar el documento completo antes de cualquier
            # escritura. Nunca se vacía primero el corpus existente.
            extracciones = extract_pdf(str(local_path))
            page_numbers = [page.page_number for page in extracciones]
            if not extracciones or page_numbers != list(range(1, len(extracciones) + 1)):
                raise ValueError(
                    f"Extraccion incompleta de {document_key}: paginas={page_numbers}"
                )

            if args.dry_run:
                logger.info(
                    "[dry-run] %s validado: %s páginas físicas; sin escrituras",
                    document_key,
                    len(extracciones),
                )
                procesadas += 1
                continue

            # Respaldo del PDF como evidencia durable (reusa el archivo ya descargado).
            object_path = f"normas/{document_key}/{file_name}"
            try:
                if desde_web:
                    respaldar_pdf(supabase, object_path, local_path)
                    supabase.table(NORMAS_TABLE).update(
                        {"file_storage_path": object_path}
                    ).eq("id", norma["id"]).execute()
            except Exception:
                logger.exception("No se pudo respaldar el PDF de %s (se continúa con el texto).", document_key)

            stats = write_pages(
                supabase, norma["id"], extracciones,
                pdf_unido=bool((norma.get("raw") or {}).get("pdf_adicionales")),
            )
            promedio = sum(p.quality for p in extracciones) / max(1, len(extracciones))
            if stats["ocr_required"]:
                estado = (
                    "text_extraction_partial"
                    if any(normalize_text(page.text) for page in extracciones)
                    else "ocr_required"
                )
            else:
                estado = "text_extracted" if promedio >= UMBRAL_BAJA_CALIDAD else "text_extracted_baja_calidad"
            mark_norma(supabase, norma["id"], estado, stats)
            certeza = nivel_certeza_norma(promedio, stats)

            if stats["baja_calidad"] > 0:
                normas_baja_calidad += 1
            if stats["con_tablas"] > 0:
                normas_con_tablas += 1
            if stats["tablas_estructuradas"] > 0:
                normas_con_tablas_aceptadas += 1
            if stats["tablas_requieren_revision"] > 0:
                normas_con_tablas_pendientes += 1
            if stats["con_formula"] > 0:
                normas_con_formula += 1
            if stats["con_grafico"] > 0:
                normas_con_grafico += 1

            processed_summaries.append({
                "document_key": document_key,
                "certeza": certeza,
                "promedio": promedio,
                "baja_calidad": stats["baja_calidad"],
                "paginas_baja_calidad": stats["paginas_baja_calidad"],
            })

            procesadas += 1
            logger.info(
                "%s | páginas: %s | certeza: %s | calidad prom: %.2f | baja calidad: %s | con tablas: %s | posible fórmula: %s | posible gráfico: %s",
                document_key, len(extracciones), certeza, promedio,
                stats["baja_calidad"], stats["con_tablas"], stats["con_formula"], stats["con_grafico"],
            )

            # Reporte automatico para revisar fidelidad vs. el PDF: solo
            # cuando hay algo que amerita ojo humano (tablas, posible
            # formula, o baja calidad), no en cada norma procesada.
            if not args.no_telegram and (
                stats["con_tablas"] > 0
                or stats["con_formula"] > 0
                or stats["con_grafico"] > 0
                or stats["baja_calidad"] > 0
            ):
                try:
                    html = construir_reporte_html(document_key, norma.get("titulo"), extracciones)
                    enviar_reporte_extraccion_telegram(document_key, html, local_path)
                except Exception:
                    logger.exception("No se pudo enviar el reporte de extracción de %s.", document_key)

        except Exception as error:
            errores += 1
            logger.exception("Error procesando %s: %s", document_key, error)
            if not args.dry_run:
                status = "pdf_download_error" if isinstance(error, PdfDownloadError) else "text_extraction_error"
                error_info = {
                    "message": str(error)[:1000],
                    "type": type(error).__name__,
                    "pdf_url": pdf_url,
                }
                if isinstance(error, PdfDownloadError):
                    error_info["http_status"] = error.status_code
                    error_info["content_type"] = error.content_type
                mark_norma(
                    supabase,
                    norma["id"],
                    status,
                    raw=norma.get("raw") if isinstance(norma.get("raw"), dict) else {},
                    error_info=error_info,
                )

    logger.info("Finalizado. Procesadas: %s | Errores: %s | Con baja calidad: %s",
                procesadas, errores, normas_baja_calidad)

    if not args.dry_run and not args.no_telegram:
        estado_despues = contar_estado_normativa(supabase)
        pdf_needs = get_pdf_needs_for_review(supabase)
        enviar_progreso_telegram(
            total_universo,
            estado_despues["con_texto"],
            procesadas,
            errores,
            normas_baja_calidad,
            estado_despues["pendientes_con_pdf"],
            estado_despues["errores_con_pdf"],
            estado_despues["sin_pdf_sin_texto"],
            normas_con_tablas,
            normas_con_tablas_aceptadas,
            normas_con_tablas_pendientes,
            normas_con_formula,
            normas_con_grafico,
            processed_summaries,
            pdf_needs,
        )


if __name__ == "__main__":
    main()

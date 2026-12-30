"""Conecta el analizador de POES (agents/poes_*.py, ya probado desde el PR
#136) con datos reales: Supabase, Storage, DeepSeek y la base de normas.

Los modulos de agents/ deliberadamente no llaman a nada real (reciben `llm`
y `buscar_normas` inyectados, para que sus pruebas no dependan de red ni
cobren). Este archivo es el unico lugar que provee esas implementaciones
reales, para no repetirlas en cada script que usa POES.
"""

from __future__ import annotations

import hashlib
import html
import json
import logging
import os
import re
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from storage3.types import CreateOrUpdateBucketOptions
from supabase import create_client

from agents.poes_costo import Tarifa
from agents.poes_informe_html import nombre_legible
from agents.poes_revision_ia import IaSinServicio
from scripts.deepseek_modelo import PARAMETROS_MODELO

logger = logging.getLogger(__name__)

BUCKET_NAME = "poes-usuarios"
_CODIGOS_REINTENTABLES = {429, 500, 502, 503, 504}
# Fallos de la cuenta: ninguna llamada va a funcionar hasta que alguien la arregle.
_CODIGOS_SIN_SERVICIO = {401: "la clave de DeepSeek no es valida", 402: "DeepSeek no tiene saldo", 403: "DeepSeek nego el acceso"}

# Tarifa de referencia para deepseek-flash.
# Verificado el 2026-12-16 contra https://api-docs.deepseek.com/quick_start/pricing:
# tarifa PICO de deepseek-flash, US$0.30 entrada (sin cache) / US$1.20 salida por
# millon de tokens (fuera de pico es la mitad). Se usa la tarifa pico para no
# cotizar por debajo del costo. Estos precios cambian del lado del proveedor sin
# aviso aqui: re-verificar de vez en cuando. Todo es configurable por variable de entorno para no requerir
# un deploy de codigo si el precio real difiere.
def tarifa_poes_desde_env() -> Tarifa:
    return Tarifa(
        usd_por_millon_entrada=float(os.getenv("POES_USD_POR_MILLON_ENTRADA", "0.30")),
        usd_por_millon_salida=float(os.getenv("POES_USD_POR_MILLON_SALIDA", "1.20")),
        usd_a_pen=float(os.getenv("POES_USD_A_PEN", "3.8")),
        multiplicador_margen=float(os.getenv("POES_MULTIPLICADOR_MARGEN", "3.0")),
        minimo_pen=float(os.getenv("POES_MINIMO_PEN", "15.0")),
    )


def load_env():
    load_dotenv()
    load_dotenv(Path.cwd().parent / ".env", override=False)


def get_supabase():
    url = os.getenv("SUPABASE_URL")
    key = os.getenv("SUPABASE_SERVICE_ROLE_KEY")
    if not url or not key:
        raise ValueError("Faltan SUPABASE_URL o SUPABASE_SERVICE_ROLE_KEY")
    return create_client(url, key)


def ensure_poes_bucket(supabase) -> None:
    """Crea el bucket privado de POES de usuarios si aun no existe (mismo
    patron que scripts/backup_pdfs_to_storage.py para digemid-documentos)."""
    existentes = {bucket.id for bucket in supabase.storage.list_buckets()}
    if BUCKET_NAME in existentes:
        return
    supabase.storage.create_bucket(
        BUCKET_NAME,
        options=CreateOrUpdateBucketOptions(public=False, allowed_mime_types=["application/pdf"]),
    )
    logger.info("Bucket de POES creado: %s", BUCKET_NAME)


def descargar_poes_pdf(supabase, storage_path: str) -> str:
    """Descarga el PDF del usuario desde Storage a un archivo temporal y
    devuelve su ruta local (pdf_extract.extract_pdf necesita una ruta, no
    bytes en memoria)."""
    contenido = supabase.storage.from_(BUCKET_NAME).download(storage_path)
    with tempfile.NamedTemporaryFile(suffix=".pdf", delete=False) as temp_file:
        temp_file.write(contenido)
        return temp_file.name


def cargar_catalogo_normas(supabase) -> dict[str, str | None]:
    """{document_key: estado_vigencia} de TODA digemid_normas, tal como
    espera agents.poes_analisis.analizar_poes."""
    filas = supabase.table("digemid_normas").select("document_key, estado_vigencia").execute().data or []
    return {f["document_key"]: f.get("estado_vigencia") for f in filas}


def cargar_normas_detalle(supabase) -> dict[str, dict]:
    """{document_key: {titulo, tipo_norma, fecha_publicacion, estado_vigencia,
    source_url, pdf_url}} de toda digemid_normas, para armar los enlaces del
    informe HTML de POES."""
    filas = (
        supabase.table("digemid_normas")
        .select("document_key, titulo, tipo_norma, fecha_publicacion, estado_vigencia, source_url, pdf_url")
        .execute()
        .data
        or []
    )
    return {f["document_key"]: f for f in filas}


def _enlace_abre(url: str) -> bool:
    """False SOLO si el enlace claramente no existe (404/410) o no responde.
    403/405/429/5xx se tratan como 'abre': muchos sitios bloquean a servidores
    o no admiten HEAD, y ocultar un enlace bueno seria peor que dejarlo."""
    for metodo in (requests.head, requests.get):
        try:
            r = metodo(url, allow_redirects=True, timeout=8, stream=True, headers={"User-Agent": "Mozilla/5.0 RegAlert"})
        except requests.RequestException:
            return False
        try:
            if r.status_code in (404, 410):
                return False
            if r.status_code < 400 or r.status_code != 405:
                return True
        finally:
            r.close()
    return True


def verificar_enlaces(urls: list[str], max_hilos: int = 8) -> dict[str, bool]:
    """{url: abre?} para los enlaces del informe; se hace al generarlo para no
    entregar PDFs rotos."""
    unicas = sorted({u for u in urls if isinstance(u, str) and u.startswith(("http://", "https://"))})
    if not unicas:
        return {}
    with ThreadPoolExecutor(max_workers=max_hilos) as pool:
        return dict(zip(unicas, pool.map(_enlace_abre, unicas)))


# Normas que el buscador general no debe traer al revisar un POES de botica: segun su propio
# ambito de aplicacion regulan otros establecimientos o actividades.
NORMAS_NO_APLICAN_BOTICA = frozenset({
    "RM-1053-2020",  # farmacovigilancia de droguerias, laboratorios y almacenes
    "DS-21-2018",    # manufactura: laboratorios que fabrican productos farmaceuticos
    "RM-779-2019",   # guia de inspeccion de manufactura
    "DS-17-2018",    # laboratorios de control de calidad
    "RM-506-2019",   # guia de inspeccion de laboratorios de control de calidad
    "RM-203-2024",   # mezclas parenterales en establecimientos de salud del III nivel
    "DS-21-2017",    # ensayos clinicos
    "DS-5-2019",     # cannabis medicinal: solo quien tiene licencia para ese uso
    "DS-26-2019",    # stock de genericos (arts. 18 a 23): su base, la 4a disposicion del DU 007-2019, vencio
})


def buscar_normas_reales(supabase, texto: str, limite: int = 8) -> list[dict]:
    """Implementacion real de NormasFn (agents/poes_revision_ia.py): busqueda
    de texto completo contra el mismo RPC que ya usa /consulta
    (buscar_paginas_texto), con el estado_vigencia real de cada norma
    encontrada -nunca se inventa ni se asume "vigente" por defecto."""
    query = (texto or "").strip()[:2000]
    if not query:
        return []

    try:
        filas = supabase.rpc("buscar_paginas_texto", {"query_texto": query, "limite": limite * 4}).execute().data or []
    except Exception:
        logger.exception("buscar_paginas_texto fallo para POES")
        return []

    vistos: dict[str, dict] = {}
    for fila in filas:
        document_key = fila.get("document_key")
        if not document_key or document_key in vistos or document_key in NORMAS_NO_APLICAN_BOTICA:
            continue
        vistos[document_key] = {
            "document_key": document_key,
            "titulo": fila.get("title") or document_key,
            "extracto": (fila.get("text_content") or "")[:1400],
        }
        if len(vistos) >= limite:
            break

    if not vistos:
        return []

    estados = (
        supabase.table("digemid_normas")
        .select("document_key, estado_vigencia")
        .in_("document_key", list(vistos.keys()))
        .execute()
        .data
        or []
    )
    for fila in estados:
        vistos[fila["document_key"]]["estado_vigencia"] = fila.get("estado_vigencia")

    return list(vistos.values())


def normas_recientes_reales(supabase, desde: datetime, limite: int = 12) -> list[dict]:
    """Implementacion real del hook `normas_recientes` de
    agents/poes_revision_ia.py: relaciones normativas CONFIRMADAS (nunca
    pendientes, no se adivina) desde `desde`, con el fragmento literal como
    evidencia -el mismo criterio de "nunca inventar" que ya rige
    digemid_norma_relaciones en el resto del proyecto."""
    relaciones = (
        supabase.table("digemid_norma_relaciones")
        .select("tipo_relacion, descripcion_afectada, fragmento_fuente, norma_afectada_id, resuelto_en")
        .eq("estado", "confirmada")
        .gte("resuelto_en", desde.isoformat())
        .order("resuelto_en", desc=True)
        .limit(limite)
        .execute()
        .data
        or []
    )
    if not relaciones:
        return []

    ids = [r["norma_afectada_id"] for r in relaciones if r.get("norma_afectada_id")]
    normas_por_id: dict[str, dict] = {}
    if ids:
        filas = (
            supabase.table("digemid_normas")
            .select("id, document_key, estado_vigencia")
            .in_("id", ids)
            .execute()
            .data
            or []
        )
        normas_por_id = {f["id"]: f for f in filas}

    resultado = []
    for r in relaciones:
        norma = normas_por_id.get(r.get("norma_afectada_id"))
        document_key = norma["document_key"] if norma else (r.get("descripcion_afectada") or "norma sin identificar")[:60]
        resultado.append({
            "document_key": document_key,
            "titulo": f"{r['tipo_relacion']}: {r.get('descripcion_afectada') or ''}"[:200],
            "extracto": (r.get("fragmento_fuente") or "")[:1400],
            "estado_vigencia": norma.get("estado_vigencia") if norma else None,
        })
    return resultado


def _post_con_reintentos(url: str, intentos: int = 3, espera_base: float = 5.0, **kwargs) -> requests.Response:
    ultimo_error: Exception | None = None
    for intento in range(1, intentos + 1):
        try:
            response = requests.post(url, **kwargs)
        except requests.RequestException as error:
            ultimo_error = error
        else:
            if response.status_code not in _CODIGOS_REINTENTABLES:
                return response
            ultimo_error = requests.HTTPError(f"{response.status_code} para {url}")
        if intento < intentos:
            logger.warning("Intento %s/%s fallo (%s), reintentando en %ss...", intento, intentos, ultimo_error, espera_base)
            time.sleep(espera_base)
    raise ultimo_error  # type: ignore[misc]


def call_deepseek_poes(system: str, user: str) -> str:
    """Implementacion real de LlmFn (agents/poes_revision_ia.py). Sin API key
    configurada, falla explicito -nunca simula una respuesta."""
    api_key = os.getenv("DEEPSEEK_API_KEY")
    if not api_key:
        raise RuntimeError("Falta DEEPSEEK_API_KEY")

    response = _post_con_reintentos(
        "https://api.deepseek.com/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={
            **PARAMETROS_MODELO,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "max_tokens": 4096,
            "temperature": 0,
        },
        timeout=90,
    )
    if response.status_code in _CODIGOS_SIN_SERVICIO:
        raise IaSinServicio(_CODIGOS_SIN_SERVICIO[response.status_code])
    response.raise_for_status()
    eleccion = response.json()["choices"][0]
    if eleccion.get("finish_reason") == "length":
        raise ValueError("DeepSeek corto la respuesta por limite de tokens")
    contenido = (eleccion["message"]["content"] or "").strip()
    return re.sub(r"^```(?:json)?|```$", "", contenido, flags=re.MULTILINE).strip()


def escapar_html(texto: str) -> str:
    """Escapa texto dinamico (IA, titulos del PDF) antes de meterlo en un
    mensaje con parse_mode HTML; sin esto un '<' o '&' hace que Telegram
    rechace el mensaje completo (400)."""
    return html.escape(texto or "", quote=False)


def avisar_admin(texto: str) -> bool:
    """Aviso al administrador (mismo chat que el vigia de saldo)."""
    chat_id = os.getenv("TELEGRAM_ADMIN_CHAT_ID") or os.getenv("TELEGRAM_CHAT_ID")
    if not chat_id:
        logger.warning("Sin chat de administrador; no se envio: %s", texto)
        return False
    return enviar_mensaje_telegram_chat(chat_id, texto)


def enviar_mensaje_telegram_chat(chat_id: str, texto: str, teclado: list[list[dict]] | None = None) -> bool:
    """A diferencia de enviar_mensaje_telegram() en otros scripts (que solo
    manda al chat del admin), esta manda a CUALQUIER chat_id -necesario
    porque un POES lo registra cualquier usuario, no solo el admin."""
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    if not token:
        logger.warning("Falta TELEGRAM_BOT_TOKEN; no se pudo avisar a %s", chat_id)
        return False
    payload = {"chat_id": chat_id, "text": texto, "parse_mode": "HTML"}
    if teclado:
        payload["reply_markup"] = json.dumps({"inline_keyboard": teclado})
    try:
        response = requests.post(f"https://api.telegram.org/bot{token}/sendMessage", data=payload, timeout=30)
        response.raise_for_status()
        return True
    except requests.RequestException:
        logger.exception("No se pudo mandar mensaje de POES a %s", chat_id)
        return False


def base_nombre_poes(file_name: str) -> str:
    """Nombre 'de fondo' de un POES para reconocer nuevas versiones del mismo
    documento: sin extension, version (v2, rev 3), (1), fechas, 'copia', 'final'
    ni 'compress'. 'Manual POES v2 (1).pdf' y 'manual-poes_final.pdf' coinciden."""
    base = re.sub(r"\.pdf$", "", (file_name or "").strip(), flags=re.I).lower()
    base = re.sub(r"\d{4}[-_.]\d{1,2}[-_.]\d{1,2}|\d{1,2}[-_.]\d{1,2}[-_.]\d{4}", " ", base)
    base = re.sub(r"\((\d+)\)", " ", base)
    base = re.sub(r"(?<![a-z])(v|ver|version|rev|revision)[\s._-]*\d+(?!\d)", " ", base)
    base = re.sub(r"(?<![a-z])(copia|copy|final|compress|compressed|nuevo|actualizado)(?![a-z])", " ", base)
    return re.sub(r"[^a-z0-9]+", "", base)


def huella_de_texto(paginas: list[str]) -> str | None:
    """SHA-256 del texto sin espacios. Mismo calculo que 2026_12_30_poes_repetidos.sql.
    None si no hay texto: dos escaneos ilegibles no son el mismo manual."""
    junto = "".join(p or "" for p in paginas).translate(str.maketrans("", "", " \t\n\r\f\v"))
    return hashlib.sha256(junto.encode("utf-8")).hexdigest() if junto else None


def buscar_mismo_contenido(supabase, fila: dict, huella: str | None) -> dict | None:
    """Otro POES de este chat con el mismo texto y un analisis que sirve. Uno sin
    procedimientos reconocidos no cuenta: volver a analizarlo si puede ayudar."""
    if not huella:
        return None
    filas = (
        supabase.table("digemid_poes")
        .select("id, file_name, estado, procedimientos_meta")
        .eq("chat_id", fila["chat_id"])
        .eq("huella_texto", huella)
        .in_("estado", ["cotizado", "confirmado_ia", "revisado"])
        .neq("id", fila["id"])
        .order("created_at", desc=True)
        .execute()
        .data
        or []
    )
    orden = ["revisado", "confirmado_ia", "cotizado"]
    utiles = sorted((f for f in filas if f.get("procedimientos_meta")), key=lambda f: orden.index(f["estado"]))
    return utiles[0] if utiles else None


def boton_web(chat_id: str, poes_id: str) -> list[list[dict]]:
    """Fila con el boton que abre el documento en la web. Durante la prueba
    (EN_PRUEBA en web-api/ajustes.ts) solo la ve el administrador."""
    try:
        ajustes = (Path(__file__).resolve().parents[1] / "supabase/functions/web-api/ajustes.ts").read_text(encoding="utf-8")
    except OSError:  # un boton que falta nunca debe tumbar una revision pagada
        return []
    admin = os.getenv("TELEGRAM_ADMIN_CHAT_ID") or os.getenv("TELEGRAM_CHAT_ID")
    if "EN_PRUEBA = false" not in ajustes and str(chat_id) != admin:
        return []
    return [[{"text": "🌐 Ver en la web", "callback_data": f"web:{poes_id}"}]]


def buscar_revision_anterior(supabase, fila: dict) -> dict | None:
    """Ultima revision ya terminada del MISMO documento de este chat (mismo
    nombre de fondo), para comparar y no volver a avisar lo ya resuelto."""
    base = base_nombre_poes(fila.get("file_name") or "")
    indicada = fila.get("anterior_id")  # la persona la eligio al subir el corregido en la web
    if not base and not indicada:
        return None
    columnas = "id, file_name, reporte_mecanico, reporte_ia, ultima_revision_ia_en, procedimientos_meta"

    def revisados(sel: str):
        return (
            supabase.table("digemid_poes")
            .select(sel)
            .eq("chat_id", fila["chat_id"])
            .eq("estado", "revisado")
            .neq("id", fila["id"])
        )

    for sel in (columnas + ", avance", columnas):  # 'avance' puede no existir aun en la base
        try:
            filas = revisados(sel).order("ultima_revision_ia_en", desc=True).limit(10).execute().data or []
            if indicada and all(f.get("id") != indicada for f in filas):  # mas antigua que las 10 ultimas
                filas += revisados(sel).eq("id", indicada).execute().data or []
            break
        except Exception:
            logger.warning("No se pudo leer la revision anterior con columnas %r", sel)
    else:
        return None
    for f in sorted(filas, key=lambda f: f.get("id") != indicada):
        if f.get("procedimientos_meta") == []:
            continue  # aquella revision no leyo ningun procedimiento: no hay con que comparar
        if (indicada and f.get("id") == indicada) or (base and base_nombre_poes(f.get("file_name") or "") == base):
            return {
                "id": f.get("id"),
                "fecha": f.get("ultima_revision_ia_en"),
                "reporte_mecanico": f.get("reporte_mecanico"),
                "reporte_ia": f.get("reporte_ia"),
                "avance": f.get("avance"),
            }
    return None


_FOOTER_PDF = (
    '<div style="width:100%;font-size:7pt;color:#555;padding:0 11mm;display:flex;justify-content:space-between;'
    'font-family:Arial,sans-serif"><span>RegAlert DIGEMID · {titulo} · Orientativo</span>'
    '<span>Pág. <span class="pageNumber"></span> de <span class="totalPages"></span></span></div>'
)


def generar_pdf_informe(documento_html: str, titulo: str = "Informe de POES") -> bytes | None:
    """HTML -> PDF A4 con Chromium (playwright). Devuelve None si playwright o
    Chromium no estan disponibles: el informe HTML sigue entregandose igual."""
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        logger.warning("playwright no esta instalado; se manda solo el HTML")
        return None
    # El pie y la numeracion los pone Chromium; se oculta el del HTML para no duplicar.
    documento_html = documento_html.replace("</head>", "<style>@page{@bottom-left{content:none}@bottom-right{content:none}}</style></head>", 1)
    try:
        with sync_playwright() as p:
            navegador = p.chromium.launch(
                args=["--no-sandbox"], executable_path=os.getenv("POES_CHROMIUM_PATH") or None
            )
            try:
                pagina = navegador.new_page()
                pagina.set_content(documento_html, wait_until="load")
                pagina.emulate_media(media="print")
                return pagina.pdf(
                    format="A4",
                    print_background=True,
                    display_header_footer=True,
                    header_template="<span></span>",
                    footer_template=_FOOTER_PDF.format(titulo=html.escape(nombre_legible(titulo)[:80])),
                    tagged=True,
                    outline=True,  # marcadores para navegar el PDF por secciones
                    margin={"top": "12mm", "bottom": "16mm", "left": "11mm", "right": "11mm"},
                )
            finally:
                navegador.close()
    except Exception:
        logger.exception("No se pudo generar el PDF del informe")
        return None


def nombre_archivo_informe(file_name: str, extension: str = "html") -> str:
    """Nombre ASCII seguro para el informe que se manda por Telegram."""
    base = re.sub(r"\.pdf$", "", file_name or "", flags=re.I)
    base = re.sub(r"[^A-Za-z0-9._-]+", "-", base).strip("-")[:60] or "poes"
    return f"Informe-POES-{base}.{extension}"


def guardar_informe_pdf(supabase, fila: dict, pdf: bytes) -> bool:
    """Guarda el informe en el bucket privado para la web. Nunca impide la
    entrega por Telegram: si falla (p. ej. migracion pendiente) solo se registra."""
    ruta = f"{fila['chat_id']}/informes/{fila['id']}.pdf"
    try:
        supabase.storage.from_(BUCKET_NAME).upload(
            ruta, pdf, {"content-type": "application/pdf", "upsert": "true"}
        )
        supabase.table("digemid_poes").update({"informe_path": ruta}).eq("id", fila["id"]).execute()
        return True
    except Exception:
        logger.warning("POES %s: no se pudo guardar el informe PDF para la web", fila["id"], exc_info=True)
        return False


def enviar_documento_telegram_chat(
    chat_id: str, nombre: str, contenido: bytes, caption: str = "", mime: str = "text/html"
) -> bool:
    """Manda un archivo (el informe HTML) a CUALQUIER chat_id. Devuelve si salio."""
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    if not token:
        logger.warning("Falta TELEGRAM_BOT_TOKEN; no se pudo mandar el informe a %s", chat_id)
        return False
    try:
        response = requests.post(
            f"https://api.telegram.org/bot{token}/sendDocument",
            data={"chat_id": chat_id, "caption": caption[:1000], "parse_mode": "HTML"},
            files={"document": (nombre, contenido, mime)},
            timeout=60,
        )
        response.raise_for_status()
        return True
    except requests.RequestException:
        logger.exception("No se pudo mandar el informe de POES a %s", chat_id)
        return False


def ventana_monitoreo_diario(horas: int = 25) -> datetime:
    """Horizonte de busqueda para normas_recientes_reales() en el monitoreo
    diario: 25h (no 24h exactas) para no dejar un hueco si el cron de un dia
    corrio con un poco de retraso respecto al de ayer."""
    return datetime.now(timezone.utc) - timedelta(hours=horas)

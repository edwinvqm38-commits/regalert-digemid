"""Segundo paso de la integracion de POES a Telegram: corre la revision CON
IA (agents/poes_revision_ia.py) sobre los POES que el usuario ya confirmo
tras ver la cotizacion (estado='confirmado_ia'). Usa el texto y los
procedimientos que ya se extrajeron en el paso mecanico -no vuelve a leer el
PDF ni a correr OCR.
"""

from __future__ import annotations

import argparse
import functools
import logging
import re
import sys
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from agents.poes_analisis import ProcedimientoPoes  # noqa: E402
from agents.poes_informe_html import construir_informe_html  # noqa: E402
from agents.poes_revision_ia import formatear_reporte_ia, revisar_poes  # noqa: E402
from scripts.poes_integracion import (  # noqa: E402
    buscar_normas_reales,
    call_deepseek_poes,
    cargar_normas_detalle,
    buscar_revision_anterior,
    enviar_documento_telegram_chat,
    generar_pdf_informe,
    enviar_mensaje_telegram_chat,
    escapar_html,
    get_supabase,
    load_env,
    nombre_archivo_informe,
    verificar_enlaces,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(name)s - %(message)s")
logger = logging.getLogger(__name__)

TABLE = "digemid_poes"
MAX_TELEGRAM_CHARS = 3800


def _procedimientos_desde_meta(meta: list[dict]) -> list[ProcedimientoPoes]:
    return [
        ProcedimientoPoes(
            numero=m["numero"],
            pagina_inicio=m["pagina_inicio"],
            paginas_fisicas=m.get("paginas_fisicas", 0),
            paginas_declaradas=m.get("paginas_declaradas"),
            inferido=bool(m.get("inferido", False)),
        )
        for m in meta
    ]


def _mensaje_resultado(texto: str) -> str:
    texto = escapar_html(texto)
    if len(texto) <= MAX_TELEGRAM_CHARS:
        return f"<b>Revisión con IA de tu POES</b>\n\n{texto}"
    # Se trunca DESPUES de escapar y sin dejar una entidad (&amp;) cortada a la mitad.
    corte = re.sub(r"&[a-z#0-9]{0,8}$", "", texto[:MAX_TELEGRAM_CHARS])
    return (
        "<b>Revisión con IA de tu POES</b>\n\n"
        f"{corte}...\n\n"
        "(Reporte truncado por longitud; el detalle completo queda guardado en tu registro.)"
    )


def _cita_en_reporte(clave: str, mecanico: dict | None) -> bool:
    """True si la norma `clave` aparece entre las citas del analisis mecanico."""
    from agents.poes_analisis import normalizar_clave
    norm = normalizar_clave(clave)
    if not norm or not mecanico:
        return False
    tipo, num, _anio = norm
    for etiquetas in (mecanico.get("normas") or {}).values():
        for etiqueta in etiquetas:
            if etiqueta.upper().startswith(f"{tipo} {num}"):
                return True
    return False


def _resumen_chat(reporte_ia) -> str:
    """Mensaje corto que acompana al informe: conteos, las acciones mas urgentes y como usar el HTML."""
    hallazgos = reporte_ia.hallazgos
    respaldados = [h for h in hallazgos if getattr(h, "origen", "ia") == "requisito_validado" or h.cita]
    sugerencias = len(hallazgos) - len(respaldados)
    altas = [h for h in respaldados if h.severidad == "alta"]
    lineas = [
        "<b>Revisión con IA de tu POES</b>",
        f"✅ <b>{len(respaldados)}</b> observaciones respaldadas por la norma ({len(altas)} de prioridad alta)."
        + (f"\n💡 {sugerencias} sugerencias opcionales de la IA (sin cita verificable)." if sugerencias else ""),
        *(
            [f"⚠️ <b>Revisión incompleta:</b> {len(reporte_ia.errores)} procedimiento(s) no se pudieron revisar; sin observaciones no significa conforme."]
            if reporte_ia.errores else []
        ),
    ]
    if altas:
        lineas.append("\n<b>Empieza por:</b>")
        vistos: set[str] = set()
        for h in sorted(altas, key=lambda x: x.pagina or x.pagina_inicio or 10**6):
            clave = h.descripcion[:60]
            if clave in vistos:
                continue
            vistos.add(clave)
            donde = f" (pág. {h.pagina or h.pagina_inicio})" if (h.pagina or h.pagina_inicio) else ""
            lineas.append(f"• {escapar_html(h.descripcion[:130])}{donde}")
            if len(vistos) == 3:
                break
    lineas.append(
        "\n📎 Te adjunto el <b>PDF</b> (para imprimir o archivar) y el <b>HTML interactivo</b>: ábrelo en el navegador "
        "para marcar lo corregido, buscar y filtrar pendientes; tu avance se guarda solo. Con «Copiar avance» y "
        "<code>/poesavance</code> lo registras aquí."
    )
    return "\n".join(lineas)[:1000]


def _entregar_informe(supabase, fila: dict, reporte_ia_texto: str) -> None:
    """Manda el informe HTML por Telegram; si no se puede, cae al texto plano."""
    chat_id = fila["chat_id"]
    poes_id = fila["id"]
    ia = fila["_reporte_ia"]
    try:
        normas = cargar_normas_detalle(supabase)
        # Solo se verifican las normas que el informe va a enlazar (las de la IA y las citadas).
        urls: list[str] = []
        usadas = {h.norma_ref for h in ia.hallazgos}
        usadas |= {k for k in normas if _cita_en_reporte(k, fila.get("reporte_mecanico"))}
        for clave in usadas:
            n = normas.get(clave) or {}
            urls += [n.get("pdf_url"), n.get("source_url")]
        documento = construir_informe_html(
            file_name=fila.get("file_name") or "POES",
            generado_en=datetime.now(timezone.utc),
            reporte_mecanico=fila.get("reporte_mecanico"),
            reporte_ia=asdict(ia),
            procedimientos_meta=fila.get("procedimientos_meta"),
            procedimiento_titulos=fila.get("procedimiento_titulos"),
            normas=normas,
            informe_id=str(poes_id)[:8],
            enlaces_ok=verificar_enlaces([u for u in urls if u]),
            revision_anterior=buscar_revision_anterior(supabase, fila),
        )
        titulo = fila.get("file_name") or "POES"
        pdf = generar_pdf_informe(documento, titulo)
        html_bytes = documento.encode("utf-8")
        if pdf:
            # El PDF es el principal (listo para imprimir en A4); el HTML va aparte, con casillas interactivas.
            enviado = enviar_documento_telegram_chat(
                chat_id, nombre_archivo_informe(titulo, "pdf"), pdf, _resumen_chat(ia), "application/pdf"
            )
            enviar_documento_telegram_chat(
                chat_id, nombre_archivo_informe(titulo, "html"), html_bytes,
                "Versión interactiva: marca las casillas y toca «Copiar avance».",
            )
            if enviado:
                return
        elif enviar_documento_telegram_chat(
            chat_id, nombre_archivo_informe(titulo, "html"), html_bytes, _resumen_chat(ia)
        ):
            return
    except Exception:
        logger.exception("No se pudo construir el informe HTML del POES %s", poes_id)
    enviar_mensaje_telegram_chat(chat_id, _mensaje_resultado(reporte_ia_texto))


def cargar_requisitos_validados(supabase) -> list[dict]:
    """Requisitos aprobados de la matriz (`validado_por` dice si fue una persona o una IA); si falla la lectura, la revision sigue sin ella."""
    try:
        return (
            supabase.table("digemid_poes_requisitos")
            .select("id, tema, requisito, norma_ref, articulo, cita, pagina_norma, validado_por")
            .eq("estado", "validado").eq("tipo_establecimiento", "botica_farmacia")
            .limit(300).execute().data or []
        )
    except Exception:
        logger.exception("No se pudieron leer los requisitos validados")
        return []


def procesar_confirmado(supabase, fila: dict) -> None:
    poes_id = fila["id"]
    chat_id = fila["chat_id"]
    try:
        paginas_texto = fila.get("paginas_texto") or []
        procedimientos = _procedimientos_desde_meta(fila.get("procedimientos_meta") or [])

        reporte_ia = revisar_poes(
            paginas_texto,
            procedimientos,
            buscar_normas=functools.partial(buscar_normas_reales, supabase),
            llm=call_deepseek_poes,
            requisitos=cargar_requisitos_validados(supabase),
        )
        reporte_ia_texto = formatear_reporte_ia(reporte_ia)
        fila["_reporte_ia"] = reporte_ia

        supabase.table(TABLE).update({
            "estado": "revisado",
            "reporte_ia": asdict(reporte_ia),
            "reporte_ia_texto": reporte_ia_texto,
            "ultima_revision_ia_en": datetime.now(timezone.utc).isoformat(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }).eq("id", poes_id).execute()

        _entregar_informe(supabase, fila, reporte_ia_texto)
        logger.info(
            "POES %s (%s) revisado con IA: %s hallazgo(s)", poes_id, chat_id, len(reporte_ia.hallazgos)
        )
    except Exception as exc:
        logger.exception("Fallo revisando con IA el POES %s", poes_id)
        supabase.table(TABLE).update({
            "estado": "error",
            "error_mensaje": f"{type(exc).__name__}: {exc}"[:500],
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }).eq("id", poes_id).execute()
        enviar_mensaje_telegram_chat(
            chat_id,
            "No pudimos completar la revisión con IA de tu POES por un error técnico. "
            "Tu pago/confirmación no se perdió: escribe a soporte para que lo reintentemos.",
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Corre la revision con IA de los POES ya confirmados por el usuario.")
    parser.add_argument("--limite", type=int, default=5, help="Maximo de POES a procesar en esta corrida.")
    args = parser.parse_args()

    load_env()
    supabase = get_supabase()

    confirmados = (
        supabase.table(TABLE)
        .select("id, chat_id, file_name, paginas_texto, procedimientos_meta, procedimiento_titulos, reporte_mecanico")
        .eq("estado", "confirmado_ia")
        .order("updated_at")
        .limit(args.limite)
        .execute()
        .data
        or []
    )
    if not confirmados:
        logger.info("No hay POES confirmados pendientes de revision con IA.")
        return

    for fila in confirmados:
        procesar_confirmado(supabase, fila)


if __name__ == "__main__":
    main()

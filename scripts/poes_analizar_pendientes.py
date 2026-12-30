"""Primer paso de la integracion de POES a Telegram: toma cada PDF subido por
un usuario (estado='pendiente_analisis' en digemid_poes) y corre el analisis
MECANICO (agents/poes_analisis.py, sin IA, gratis) + la cotizacion de la
revision con IA (agents/poes_costo.py). Deja el resultado listo y avisa al
usuario por Telegram con un boton para confirmar o cancelar la revision con
IA -nunca se gasta en IA sin que el usuario vea el precio primero.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.append(str(PROJECT_ROOT))

from agents.pdf_extract import extract_pdf  # noqa: E402
from agents.poes_analisis import analizar_poes, formatear_reporte  # noqa: E402
from agents.poes_costo import cotizar  # noqa: E402
from agents.poes_normas_faltantes import marcar_cargadas, registrar_faltantes  # noqa: E402
from agents.poes_revision_ia import texto_de_procedimiento, titulo_de  # noqa: E402
from scripts.poes_integracion import (  # noqa: E402
    boton_web,
    buscar_mismo_contenido,
    buscar_revision_anterior,
    huella_de_texto,
    cargar_catalogo_normas,
    descargar_poes_pdf,
    enviar_mensaje_telegram_chat,
    ensure_poes_bucket,
    escapar_html,
    get_supabase,
    load_env,
    tarifa_poes_desde_env,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(name)s - %(message)s")
logger = logging.getLogger(__name__)

TABLE = "digemid_poes"
# Con menos texto leido, la revision pagada juzgaria un manual que casi no vio.
LECTURA_MINIMA_PCT = 50
# No empezar otro cerca del limite del job: cortarlo a medias lo deja sin respuesta.
MINUTOS_POR_CORRIDA = 45


def _teclado_confirmacion(poes_id: str) -> list[list[dict]]:
    return [[
        {"text": "✅ Pagar y revisar con IA", "callback_data": f"poes:confirmar:{poes_id}"},
        {"text": "❌ Cancelar", "callback_data": f"poes:cancelar:{poes_id}"},
    ]]


def _mensaje_resultado(reporte_texto: str, cotizacion) -> str:
    return (
        "<b>Análisis de tu POES</b>\n\n"
        f"{escapar_html(reporte_texto)}\n\n"
        "<b>Revisión con IA (opcional)</b>\n"
        f"Contrasta cada procedimiento contra las normas vigentes de la base. "
        f"Precio: <b>S/ {cotizacion.precio_pen:.2f}</b> "
        f"({cotizacion.procedimientos} procedimiento(s), {cotizacion.paginas} página(s)), pago único por Yape. La revisión empieza al verificar el pago.\n\n"
        "¿Deseas continuar?"
    )


def _mensaje_repetido(igual: dict) -> str:
    nombre = escapar_html(igual.get("file_name") or "tu manual")
    siguiente = {
        "revisado": "Ya lo revisé con IA. Corrige sus observaciones y sube el PDF corregido: te muestro qué se resolvió.",
        "confirmado_ia": "Su revisión con IA está en curso. No tienes que pagar otra vez.",
    }.get(igual["estado"], "Ya está analizado y falta decidir la revisión con IA. Los botones están en el mensaje de ese análisis.")
    return (
        f"📄 <b>Este manual tiene el mismo contenido que {nombre}</b>\n\n"
        f"No lo analicé de nuevo ni se te cobrará nada. {siguiente}"
    )


def _mensaje_ilegible(reporte_texto: str) -> str:
    """Con la mayor parte del texto sin leer la revision saldria vacia: no se ofrece ni se cobra."""
    return (
        "<b>Análisis de tu POES</b>\n\n"
        f"{escapar_html(reporte_texto)}\n\n"
        "No pude leer la mayor parte del documento, así que no te ofrezco la revisión con IA ni se te "
        "cobrará nada. Comprueba que el PDF sea el manual completo y legible, y vuelve a subirlo con <code>/poes</code>."
    )


def procesar_pendiente(supabase, fila: dict, catalogo: dict) -> None:
    poes_id = fila["id"]
    chat_id = fila["chat_id"]
    pdf_local = None
    try:
        pdf_local = descargar_poes_pdf(supabase, fila["storage_path"])
        extracciones = extract_pdf(pdf_local)
        paginas_texto = [p.text for p in extracciones]

        huella = huella_de_texto(paginas_texto)
        igual = buscar_mismo_contenido(supabase, fila, huella)
        if igual:
            supabase.table(TABLE).update({
                "estado": "cancelado",
                "igual_a": igual["id"],
                "huella_texto": huella,
                "total_paginas": len(paginas_texto),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }).eq("id", poes_id).execute()
            enviar_mensaje_telegram_chat(chat_id, _mensaje_repetido(igual), boton_web(chat_id, igual["id"]))
            logger.info("POES %s: mismo contenido que %s; no se analiza ni se cobra", poes_id, igual["id"])
            return

        reporte = analizar_poes(paginas_texto, catalogo)
        try:
            marcar_cargadas(supabase, catalogo)
            registrar_faltantes(supabase, poes_id, reporte.normas.get("no_esta_en_base", []))
        except Exception:  # la cola nunca debe tumbar el analisis (p. ej. migracion pendiente)
            logger.warning("POES %s: no se pudo registrar la cola de normas faltantes", poes_id, exc_info=True)
        reporte_texto = formatear_reporte(reporte)
        titulos = [
            titulo_de(texto_de_procedimiento(paginas_texto, p), p.numero)
            for p in reporte.procedimientos
        ]
        cotizacion = cotizar(paginas_texto, len(reporte.procedimientos), tarifa_poes_desde_env())

        procedimientos_meta = [
            {
                "numero": p.numero,
                "pagina_inicio": p.pagina_inicio,
                "paginas_fisicas": p.paginas_fisicas,
                "paginas_declaradas": p.paginas_declaradas,
                "inferido": p.inferido,
            }
            for p in reporte.procedimientos
        ]
        reporte_mecanico = asdict(reporte)
        reporte_mecanico["lectura_pct"] = reporte.lectura_pct

        revisable = bool(reporte.procedimientos) and reporte.lectura_pct >= LECTURA_MINIMA_PCT
        supabase.table(TABLE).update({
            "estado": "cotizado" if revisable else "error",
            "error_mensaje": None if revisable else f"Texto ilegible ({reporte.lectura_pct:.0f}% leido): no se ofrece la revision con IA",
            "total_paginas": len(paginas_texto),
            "procedimiento_titulos": titulos,
            "paginas_texto": paginas_texto,
            "huella_texto": huella,
            "anterior_id": fila.get("anterior_id") or (buscar_revision_anterior(supabase, fila) or {}).get("id"),
            "procedimientos_meta": procedimientos_meta,
            "reporte_mecanico": reporte_mecanico,
            "reporte_mecanico_texto": reporte_texto,
            "cotizacion": asdict(cotizacion),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }).eq("id", poes_id).execute()

        if not enviar_mensaje_telegram_chat(
            chat_id,
            _mensaje_resultado(reporte_texto, cotizacion) if revisable else _mensaje_ilegible(reporte_texto),
            [*(_teclado_confirmacion(poes_id) if revisable else []), *boton_web(chat_id, poes_id)] or None,
        ):
            logger.warning("POES %s: analizado pero NO se pudo avisar al chat %s", poes_id, chat_id)
        logger.info("POES %s (%s) analizado y cotizado: S/ %.2f", poes_id, chat_id, cotizacion.precio_pen)
    except Exception as exc:
        logger.exception("Fallo analizando POES %s", poes_id)
        supabase.table(TABLE).update({
            "estado": "error",
            "error_mensaje": f"{type(exc).__name__}: {exc}"[:500],
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }).eq("id", poes_id).execute()
        enviar_mensaje_telegram_chat(
            chat_id,
            "No pudimos analizar tu POES (puede ser un PDF dañado o ilegible). "
            "Intenta subirlo de nuevo con <code>/poes</code>, o contacta soporte si el problema persiste.",
        )
    finally:
        if pdf_local and os.path.exists(pdf_local):
            os.unlink(pdf_local)


def main() -> None:
    parser = argparse.ArgumentParser(description="Analiza mecanicamente y cotiza los POES pendientes de revision.")
    parser.add_argument("--limite", type=int, default=5, help="Maximo de POES a procesar en esta corrida.")
    args = parser.parse_args()

    load_env()
    supabase = get_supabase()
    ensure_poes_bucket(supabase)

    pendientes = (
        supabase.table(TABLE)
        .select("id, chat_id, file_name, storage_path, anterior_id")
        .eq("estado", "pendiente_analisis")
        .order("created_at")
        .limit(args.limite)
        .execute()
        .data
        or []
    )
    if not pendientes:
        logger.info("No hay POES pendientes de analisis.")
        return

    catalogo = cargar_catalogo_normas(supabase)
    limite = time.monotonic() + MINUTOS_POR_CORRIDA * 60
    for fila in pendientes:
        if time.monotonic() > limite:
            logger.warning("Se acabo el tiempo de esta corrida; el resto sigue en cola.")
            break
        procesar_pendiente(supabase, fila, catalogo)


if __name__ == "__main__":
    main()

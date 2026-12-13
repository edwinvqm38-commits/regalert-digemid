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
from agents.poes_revision_ia import formatear_reporte_ia, revisar_poes  # noqa: E402
from scripts.poes_integracion import (  # noqa: E402
    buscar_normas_reales,
    call_deepseek_poes,
    enviar_mensaje_telegram_chat,
    escapar_html,
    get_supabase,
    load_env,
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
        )
        reporte_ia_texto = formatear_reporte_ia(reporte_ia)

        supabase.table(TABLE).update({
            "estado": "revisado",
            "reporte_ia": asdict(reporte_ia),
            "reporte_ia_texto": reporte_ia_texto,
            "ultima_revision_ia_en": datetime.now(timezone.utc).isoformat(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }).eq("id", poes_id).execute()

        enviar_mensaje_telegram_chat(chat_id, _mensaje_resultado(reporte_ia_texto))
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
        .select("id, chat_id, paginas_texto, procedimientos_meta")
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

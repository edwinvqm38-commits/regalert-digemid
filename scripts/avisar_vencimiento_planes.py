"""Avisa a los clientes con plan pagado que su plan esta por vencer o vencio.

Tres avisos por ciclo: 3 dias antes, el mismo dia y al dia siguiente. No guarda
estado: decide solo por la fecha de fin, asi que debe correr UNA vez al dia
(una segunda corrida el mismo dia repetiria el aviso).
"""

import logging
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.finalizar_pruebas_vencidas import (  # noqa: E402
    NIVEL_PRECIOS,
    enviar_mensaje,
    get_supabase,
    load_env,
)

logger = logging.getLogger(__name__)

LIMA = timezone(timedelta(hours=-5))  # Peru no usa horario de verano
DIAS_AVISO = (3, 0, -1)  # dias que faltan para fecha_fin
NOMBRES_PLAN = {"basico": "Básico", "consultoria": "Consultoría", "empresarial": "Empresarial"}


def mensaje_vencimiento(nivel: str, fecha_fin: date, hoy: date) -> tuple[str, dict]:
    nombre = NOMBRES_PLAN[nivel]
    fecha = fecha_fin.strftime("%d/%m/%Y")
    dias = (fecha_fin - hoy).days

    if dias < 0:
        texto = (
            f"⏰ <b>Tu plan {nombre} venció el {fecha}.</b>\n\n"
            "Tus alertas de DIGEMID siguen llegando gratis. "
            "Para recuperar tus consultas con IA, renueva aquí:"
        )
    else:
        cuando = "vence hoy" if dias == 0 else f"vence en {dias} días ({fecha})"
        texto = (
            f"⏰ <b>Tu plan {nombre} {cuando}.</b>\n\n"
            "Si renuevas antes de que venza, los 30 días se suman a los que te quedan."
        )

    botones = {
        "inline_keyboard": [
            [{"text": f"Renovar {nombre} — S/{NIVEL_PRECIOS[nivel]}/mes", "callback_data": f"plan:{nivel}"}]
        ]
    }
    return texto, botones


def planes_por_avisar(supabase, hoy: date) -> list[dict]:
    fechas = [(hoy + timedelta(days=dias)).isoformat() for dias in DIAS_AVISO]
    response = (
        supabase.table("digemid_suscripciones")
        .select("telegram_chat_id, nivel, fecha_fin")
        .eq("estado", "activo")
        .in_("nivel", list(NIVEL_PRECIOS))
        .in_("fecha_fin", fechas)
        .execute()
    )
    return response.data or []


def main() -> None:
    load_env()
    supabase = get_supabase()
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    if not token:
        raise SystemExit("Falta TELEGRAM_BOT_TOKEN")

    hoy = datetime.now(LIMA).date()
    filas = planes_por_avisar(supabase, hoy)
    logger.info("Planes por avisar: %s", len(filas))

    for fila in filas:
        texto, botones = mensaje_vencimiento(fila["nivel"], date.fromisoformat(fila["fecha_fin"]), hoy)
        try:
            enviar_mensaje(token, fila["telegram_chat_id"], texto, botones)
        except Exception:  # un cliente inalcanzable no debe dejar sin aviso a los demas
            logger.exception("No se pudo avisar un vencimiento")


if __name__ == "__main__":
    main()

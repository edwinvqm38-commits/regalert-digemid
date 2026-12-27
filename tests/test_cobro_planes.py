"""Avisos de vencimiento de planes pagados y texto de cobro del POES.

Usa unittest (no funciones sueltas) porque el CI corre `unittest discover`.
"""

import unittest
from datetime import date
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from scripts import avisar_vencimiento_planes as avisos
from scripts import poes_analizar_pendientes as poes

HOY = date(2026, 12, 27)


class MensajeVencimiento(unittest.TestCase):
    def test_antes_de_vencer(self):
        texto, botones = avisos.mensaje_vencimiento("basico", date(2026, 12, 30), HOY)
        self.assertIn("vence en 3 días (30/12/2026)", texto)
        self.assertIn("se suman", texto)
        boton = botones["inline_keyboard"][0][0]
        self.assertEqual(boton["callback_data"], "plan:basico")
        self.assertIn("S/29", boton["text"])

    def test_el_mismo_dia(self):
        self.assertIn("vence hoy", avisos.mensaje_vencimiento("consultoria", HOY, HOY)[0])

    def test_ya_vencido_no_promete_sumar_dias(self):
        texto, _ = avisos.mensaje_vencimiento("empresarial", date(2026, 12, 26), HOY)
        self.assertIn("venció el 26/12/2026", texto)
        self.assertNotIn("se suman", texto)


class SeleccionDePlanes(unittest.TestCase):
    def test_solo_planes_pagados_activos_en_las_tres_fechas(self):
        consulta = MagicMock()
        for metodo in ("select", "eq", "in_"):
            getattr(consulta, metodo).return_value = consulta
        consulta.execute.return_value = MagicMock(data=None)
        supabase = MagicMock()
        supabase.table.return_value = consulta

        self.assertEqual(avisos.planes_por_avisar(supabase, HOY), [])
        consulta.eq.assert_called_once_with("estado", "activo")
        consulta.in_.assert_any_call("fecha_fin", ["2026-12-30", "2026-12-27", "2026-12-26"])
        consulta.in_.assert_any_call("nivel", ["basico", "consultoria", "empresarial"])

    def test_un_cliente_inalcanzable_no_corta_a_los_demas(self):
        filas = [
            {"telegram_chat_id": c, "nivel": "basico", "fecha_fin": "2026-12-30"} for c in ("1", "2")
        ]
        with patch.object(avisos, "load_env"), patch.object(avisos, "get_supabase"), patch.dict(
            "os.environ", {"TELEGRAM_BOT_TOKEN": "x"}
        ), patch.object(avisos, "planes_por_avisar", return_value=filas), patch.object(
            avisos, "enviar_mensaje", side_effect=[RuntimeError("sin red"), None]
        ) as enviar, self.assertLogs(avisos.logger, "ERROR"):
            avisos.main()
        self.assertEqual(enviar.call_count, 2)


class CobroPoes(unittest.TestCase):
    def test_el_mensaje_avisa_que_se_paga_antes_de_revisar(self):
        cotizacion = SimpleNamespace(precio_pen=15.0, procedimientos=4, paginas=20)
        mensaje = poes._mensaje_resultado("ok", cotizacion)
        self.assertIn("Precio: <b>S/ 15.00</b>", mensaje)
        self.assertIn("La revisión empieza al verificar el pago", mensaje)


if __name__ == "__main__":
    unittest.main()

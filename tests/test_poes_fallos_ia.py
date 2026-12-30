"""Una revision de POES pagada nunca se entrega vacia o a medias porque fallo la IA."""
import json
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from agents.poes_analisis import ProcedimientoPoes  # noqa: E402
from agents.poes_costo import cotizar  # noqa: E402
from agents.poes_revision_ia import IaSinServicio, revisar_poes  # noqa: E402
from scripts import check_deepseek_balance as saldo  # noqa: E402
from scripts import poes_analizar_pendientes as analizar  # noqa: E402
from scripts import poes_integracion as integracion  # noqa: E402
from scripts import poes_revisar_confirmados as revisar  # noqa: E402

PROCS = [ProcedimientoPoes(numero=n, pagina_inicio=n, paginas_fisicas=1, paginas_declaradas=1) for n in (1, 2)]
PAGINAS = ["RECEPCION DE PRODUCTOS\npaso", "LIMPIEZA DEL LOCAL\npaso"]
NORMAS = [{"document_key": "RM-1", "titulo": "BPA", "extracto": "texto"}]
VACIO = json.dumps({"hallazgos": []})


def _revisar(llm):
    return revisar_poes(PAGINAS, PROCS, lambda _t: NORMAS, llm)


class RevisarPoesTests(unittest.TestCase):
    def test_sin_saldo_detiene_la_revision(self):
        llm = MagicMock(side_effect=IaSinServicio("sin saldo"))
        with self.assertRaises(IaSinServicio):
            _revisar(llm)
        self.assertEqual(llm.call_count, 1)

    def test_una_respuesta_ilegible_no_cuenta_como_sin_observaciones(self):
        rep = _revisar(lambda _s, _u: "no es json")
        self.assertEqual(rep.fallos_ia, 2)
        self.assertEqual(len(rep.errores), 2)

    def test_una_respuesta_ilegible_se_pide_otra_vez(self):
        rep = _revisar(MagicMock(side_effect=["", VACIO, VACIO]))
        self.assertEqual((rep.fallos_ia, rep.errores), (0, []))


class LlamadaDeepseekTests(unittest.TestCase):
    def _llamar(self, estado, cuerpo=None):
        respuesta = MagicMock(status_code=estado)
        respuesta.json.return_value = cuerpo
        with patch.dict("os.environ", {"DEEPSEEK_API_KEY": "k"}), \
                patch.object(integracion.requests, "post", return_value=respuesta) as post:
            return integracion.call_ia_poes("s", "u"), post

    def test_sin_saldo_o_clave_invalida(self):
        for estado in (401, 402, 403):
            with self.assertRaises(IaSinServicio):
                self._llamar(estado)

    def test_respuesta_cortada_es_error(self):
        with self.assertRaises(ValueError):
            self._llamar(200, {"choices": [{"finish_reason": "length", "message": {"content": "{"}}]})

    def test_pide_el_modelo_actual_sin_razonamiento(self):
        texto, post = self._llamar(200, {"choices": [{"finish_reason": "stop", "message": {"content": VACIO}}]})
        self.assertEqual(texto, VACIO)
        self.assertEqual(post.call_args.kwargs["json"]["model"], "deepseek-flash")
        self.assertEqual(post.call_args.kwargs["json"]["thinking"], {"type": "disabled"})


class OtrasIaTests(unittest.TestCase):
    def _llamar(self, ia, estado, cuerpo, texto="", **env):
        respuesta = MagicMock(status_code=estado, text=texto)
        respuesta.json.return_value = cuerpo
        if estado != 200:
            respuesta.raise_for_status.side_effect = integracion.requests.HTTPError(str(estado))
        claves = {"ANTHROPIC_API_KEY": "ka", "OPENAI_API_KEY": "ko", "POES_IA": ia, **env}
        with patch.dict("os.environ", claves), \
                patch.object(integracion.requests, "post", return_value=respuesta) as post:
            return integracion.call_ia_poes("s", "u"), post

    def test_claude(self):
        bloques = [{"type": "thinking", "thinking": ""}, {"type": "text", "text": f"```json\n{VACIO}\n```"}]
        texto, post = self._llamar("claude", 200, {"stop_reason": "end_turn", "content": bloques})
        self.assertEqual(texto, VACIO)
        self.assertEqual(post.call_args.args[0], "https://api.anthropic.com/v1/messages")
        self.assertEqual(post.call_args.kwargs["headers"]["x-api-key"], "ka")
        cuerpo = post.call_args.kwargs["json"]
        self.assertEqual((cuerpo["model"], cuerpo["system"]), ("claude-sonnet-5-6", "s"))
        self.assertNotIn("temperature", cuerpo)

    def test_openai(self):
        texto, post = self._llamar(
            "openai", 200, {"choices": [{"finish_reason": "stop", "message": {"content": VACIO}}]}
        )
        self.assertEqual(texto, VACIO)
        self.assertEqual(post.call_args.kwargs["json"]["model"], "gpt-6.1-sol")

    def test_respuesta_cortada_o_rechazada_es_error(self):
        for motivo in ("max_tokens", "refusal"):
            with self.assertRaises(ValueError):
                self._llamar("claude", 200, {"stop_reason": motivo, "content": []})

    def test_sin_saldo_deja_la_revision_en_cola(self):
        casos = (("claude", 402, ""), ("claude", 400, "Your credit balance is too low"),
                 ("openai", 429, '{"error": {"type": "insufficient_quota"}}'))
        for ia, estado, texto in casos:
            with self.assertRaisesRegex(IaSinServicio, "no tiene saldo"):
                self._llamar(ia, estado, {}, texto)

    def test_un_pedido_mal_armado_no_se_confunde_con_falta_de_saldo(self):
        with self.assertRaises(integracion.requests.HTTPError):
            self._llamar("claude", 400, {}, "invalid_request_error")

    def test_la_tarifa_sigue_a_la_ia_elegida(self):
        casos = (("", "", 0.30), ("claude", "", 2.0), ("claude", "claude-opus-5-6", 4.0), ("claude", "nuevo", 4.0))
        for ia, modelo, esperado in casos:
            with patch.dict("os.environ", {"POES_IA": ia, "POES_IA_MODELO": modelo}):
                self.assertEqual(integracion.tarifa_poes_desde_env().usd_por_millon_entrada, esperado)

    def test_el_precio_por_manual_es_fijo_con_cualquier_ia(self):
        with patch.dict("os.environ", {"POES_IA": "claude", "POES_IA_MODELO": "claude-opus-5-6"}):
            cotizacion = cotizar(["x" * 3000] * 400, 60, integracion.tarifa_poes_desde_env())
        self.assertEqual(cotizacion.precio_pen, 15.0)

    def test_una_ia_desconocida_falla_explicito(self):
        with patch.dict("os.environ", {"POES_IA": "otra"}), self.assertRaises(ValueError):
            integracion.call_ia_poes("s", "u")


class ProcesarConfirmadoTests(unittest.TestCase):
    def setUp(self):
        self.supabase = MagicMock()
        self.fila = {
            "id": "p1", "chat_id": "7", "file_name": "m.pdf", "paginas_texto": PAGINAS, "error_mensaje": None,
            "procedimientos_meta": [{"numero": 1, "pagina_inicio": 1, "paginas_fisicas": 1}],
        }
        for nombre in ("avisar_admin", "enviar_mensaje_telegram_chat", "_entregar_informe", "buscar_normas_reales"):
            parche = patch.object(revisar, nombre)
            setattr(self, nombre.strip("_"), parche.start())
            self.addCleanup(parche.stop)
        self.buscar_normas_reales.return_value = NORMAS
        parche = patch.object(revisar, "cargar_requisitos_validados", return_value=[])
        parche.start()
        self.addCleanup(parche.stop)

    def _procesar(self, **llm):
        with patch.object(revisar, "call_ia_poes", **llm):
            seguir = revisar.procesar_confirmado(self.supabase, self.fila)
        llamadas = self.supabase.table.return_value.update.call_args_list
        return seguir, llamadas[-1].args[0] if llamadas else None

    def test_revision_completa_se_entrega(self):
        seguir, cambios = self._procesar(return_value=VACIO)
        self.assertTrue(seguir)
        self.assertEqual((cambios["estado"], cambios["error_mensaje"]), ("revisado", None))
        self.entregar_informe.assert_called_once()

    def test_sin_saldo_queda_en_cola_y_avisa_una_vez(self):
        seguir, cambios = self._procesar(side_effect=IaSinServicio("DeepSeek no tiene saldo"))
        self.assertFalse(seguir)
        self.assertNotIn("estado", cambios)
        self.fila["error_mensaje"] = cambios["error_mensaje"]
        self._procesar(side_effect=IaSinServicio("DeepSeek no tiene saldo"))
        self.avisar_admin.assert_called_once()
        self.enviar_mensaje_telegram_chat.assert_called_once()
        self.entregar_informe.assert_not_called()

    def test_un_fallo_parcial_se_reintenta_sin_entregar(self):
        _, cambios = self._procesar(side_effect=TimeoutError())
        self.assertNotIn("estado", cambios)
        self.assertEqual(revisar.intentos_previos(cambios["error_mensaje"]), 1)
        self.entregar_informe.assert_not_called()

    def test_tras_el_ultimo_intento_pasa_a_error_y_avisa(self):
        self.fila["error_mensaje"] = f"REINTENTO {revisar.MAX_INTENTOS - 1}: x"
        _, cambios = self._procesar(side_effect=TimeoutError())
        self.assertEqual(cambios["estado"], "error")
        self.avisar_admin.assert_called_once()

    def test_sin_procedimientos_no_se_entrega_un_informe_vacio(self):
        self.fila["procedimientos_meta"] = []
        _, cambios = self._procesar(return_value=VACIO)
        self.assertEqual(cambios["estado"], "error")
        self.entregar_informe.assert_not_called()

    def test_la_espera_empieza_tras_varios_intentos(self):
        ahora = datetime.now(timezone.utc)
        hace_poco = (ahora - timedelta(minutes=15)).isoformat()
        self.assertTrue(revisar.toca_revisar({"error_mensaje": "REINTENTO 2: x", "updated_at": hace_poco}, ahora))
        self.assertFalse(revisar.toca_revisar({"error_mensaje": "REINTENTO 3: x", "updated_at": hace_poco}, ahora))
        hace_horas = (ahora - timedelta(hours=7)).isoformat()
        self.assertTrue(revisar.toca_revisar({"error_mensaje": "REINTENTO 3: x", "updated_at": hace_horas}, ahora))


class AnalizarPendienteTests(unittest.TestCase):
    def test_un_documento_ilegible_no_se_ofrece_para_pagar(self):
        supabase = MagicMock()
        with patch.object(analizar, "descargar_poes_pdf", return_value="/no/existe.pdf"), \
                patch.object(analizar, "extract_pdf", return_value=[MagicMock(text="")]), \
                patch.object(analizar, "enviar_mensaje_telegram_chat") as enviar:
            analizar.procesar_pendiente(supabase, {"id": "p", "chat_id": "7", "storage_path": "x"}, {})
        guardado = [c.args[0] for c in supabase.table.return_value.update.call_args_list if "estado" in c.args[0]]
        self.assertEqual(guardado[-1]["estado"], "error")
        self.assertIn("Texto ilegible", guardado[-1]["error_mensaje"])
        self.assertIsNone(enviar.call_args.args[2])
        self.assertIn("ni se te cobrará", enviar.call_args.args[1])


    def test_el_mismo_contenido_no_se_analiza_ni_se_cobra_otra_vez(self):
        supabase = MagicMock()
        with patch.object(analizar, "descargar_poes_pdf", return_value="/no/existe.pdf"), \
                patch.object(analizar, "extract_pdf", return_value=[MagicMock(text="POE 1")]), \
                patch.object(analizar, "buscar_mismo_contenido", return_value={"id": "viejo", "file_name": "a<b.pdf", "estado": "revisado"}), \
                patch.object(analizar, "analizar_poes") as analisis, \
                patch.object(analizar, "enviar_mensaje_telegram_chat") as enviar:
            analizar.procesar_pendiente(supabase, {"id": "p", "chat_id": "7", "file_name": "b.pdf", "storage_path": "x"}, {})
        analisis.assert_not_called()
        guardado = supabase.table.return_value.update.call_args.args[0]
        self.assertEqual((guardado["estado"], guardado["igual_a"]), ("cancelado", "viejo"))
        self.assertNotIn("cotizacion", guardado)
        self.assertIn("a&lt;b.pdf", enviar.call_args.args[1])


class ProbarModeloTests(unittest.TestCase):
    def test_distingue_modelo_retirado_de_modelo_sano(self):
        mala = MagicMock(status_code=400, text="Model Not Exist")
        buena = MagicMock(status_code=200)
        buena.json.return_value = {"model": "deepseek-flash", "choices": [{"message": {"content": "ok"}}]}
        with patch.object(saldo.requests, "post", side_effect=[mala, buena]):
            self.assertIn("Model Not Exist", saldo.probar_modelo("k"))
            self.assertIsNone(saldo.probar_modelo("k"))


if __name__ == "__main__":
    unittest.main()

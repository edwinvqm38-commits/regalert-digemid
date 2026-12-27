import json
import unittest

from agents.poes_analisis import ProcedimientoPoes
from agents.poes_revision_ia import parsear_cobertura, revisar_poes, seleccionar_requisitos

REQS = [
    {"id": "r1", "tema": "Temperatura", "requisito": "Registrar la temperatura y humedad del almacén diariamente",
     "norma_ref": "RM-554-2022-MINSA", "articulo": "Numeral 5.1", "cita": "se debe registrar la temperatura"},
    {"id": "r2", "tema": "Capacitación", "requisito": "Capacitar al personal en buenas prácticas",
     "norma_ref": "RM-810-2024-MINSA", "articulo": "", "cita": "el personal debe ser capacitado"},
]


class CoberturaTest(unittest.TestCase):
    def test_seleccion_por_palabras(self):
        sel = seleccionar_requisitos("Control de temperatura y humedad del almacén", REQS)
        self.assertEqual([r["id"] for r in sel], ["r1"])

    def test_parcial_y_falta_se_vuelven_observaciones_con_respaldo_del_requisito(self):
        resp = json.dumps({"cobertura": [
            {"id": "r1", "estado": "falta", "pagina": 2, "accion": "Agregar registro", "texto_sugerido": "Se registra a diario."},
            {"id": "r2", "estado": "cubre", "poes_cita": "x"},
            {"id": "zzz", "estado": "falta"},
        ]})
        h, d = parsear_cobertura(resp, REQS, "POE 001", rango_paginas=(1, 3))
        self.assertEqual(len(h), 1)
        self.assertEqual((h[0].norma_ref, h[0].articulo, h[0].cita, h[0].severidad, h[0].pagina),
                         ("RM-554-2022-MINSA", "Numeral 5.1", "se debe registrar la temperatura", "alta", 2))
        self.assertEqual(d, 1)

    def test_respuesta_invalida_no_rompe(self):
        self.assertEqual(parsear_cobertura("no json", REQS, "P"), ([], 0))

    def test_revisar_poes_incluye_cobertura(self):
        paginas = ["PROCEDIMIENTO DE ALMACENAMIENTO\nControl de temperatura y humedad del almacén"]
        proc = ProcedimientoPoes(numero=1, pagina_inicio=1, paginas_fisicas=1, paginas_declaradas=None)
        normas = [{"document_key": "N1", "titulo": "t", "extracto": "x", "estado_vigencia": "vigente"}]

        def llm(system, user):
            if "REQUISITOS VALIDADOS" in user:
                return json.dumps({"cobertura": [{"id": "r1", "estado": "parcial", "pagina": 1, "accion": "a"}]})
            return json.dumps({"hallazgos": []})

        rep = revisar_poes(paginas, [proc], lambda _t: normas, llm, requisitos=REQS)
        self.assertEqual([h.norma_ref for h in rep.hallazgos], ["RM-554-2022-MINSA"])
        self.assertEqual(rep.hallazgos[0].numero, 1)

    def test_un_requisito_cubierto_en_un_procedimiento_no_falta_en_los_demas(self):
        paginas = ["PROCEDIMIENTO DE ALMACENAMIENTO\nControl de temperatura y humedad del almacén",
                   "PROCEDIMIENTO DE LIMPIEZA\nLimpieza de temperatura y humedad del almacén"]
        procs = [ProcedimientoPoes(numero=1, pagina_inicio=1, paginas_fisicas=1, paginas_declaradas=None),
                 ProcedimientoPoes(numero=2, pagina_inicio=2, paginas_fisicas=1, paginas_declaradas=None)]
        normas = [{"document_key": "N1", "titulo": "t", "extracto": "x", "estado_vigencia": "vigente"}]

        def llm(system, user):
            if "REQUISITOS VALIDADOS" in user:
                estado = "cubre" if "ALMACENAMIENTO" in user else "falta"
                return json.dumps({"cobertura": [{"id": "r1", "estado": estado, "pagina": 1, "accion": "a"}]})
            return json.dumps({"hallazgos": []})

        rep = revisar_poes(paginas, procs, lambda _t: normas, llm, requisitos=REQS)
        self.assertEqual(rep.hallazgos, [])

    def test_un_requisito_que_falta_en_varios_procedimientos_se_reporta_una_vez(self):
        paginas = ["PROCEDIMIENTO A\nControl de temperatura y humedad del almacén",
                   "PROCEDIMIENTO B\nRegistro de temperatura y humedad del almacén"]
        procs = [ProcedimientoPoes(numero=1, pagina_inicio=1, paginas_fisicas=1, paginas_declaradas=None),
                 ProcedimientoPoes(numero=2, pagina_inicio=2, paginas_fisicas=1, paginas_declaradas=None)]
        normas = [{"document_key": "N1", "titulo": "t", "extracto": "x", "estado_vigencia": "vigente"}]

        def llm(system, user):
            if "REQUISITOS VALIDADOS" in user:
                return json.dumps({"cobertura": [{"id": "r1", "estado": "falta", "pagina": 1, "accion": "a"}]})
            return json.dumps({"hallazgos": []})

        rep = revisar_poes(paginas, procs, lambda _t: normas, llm, requisitos=REQS)
        self.assertEqual(len(rep.hallazgos), 1)


if __name__ == "__main__":
    unittest.main()


class ValidadoPorPersonaTest(unittest.TestCase):
    def test_solo_un_chat_id_cuenta_como_persona(self):
        from agents.poes_revision_ia import validado_por_persona
        for v in ("123456", "-100123", 123456):
            self.assertTrue(validado_por_persona(v), v)
        for v in (None, "", "claude:revision-2026-12-22", "chatgpt:ok", "claude:revision (propuesta chatgpt:ok)"):
            self.assertFalse(validado_por_persona(v), v)

    def test_la_marca_llega_del_requisito_al_informe(self):
        import json
        from dataclasses import asdict
        from agents.poes_informe_html import _Referencias, construir_filas
        from agents.poes_revision_ia import parsear_cobertura
        normas = {"N1": {"document_key": "N1", "estado_vigencia": "vigente"}}
        for marca, nivel, texto in (("claude:revision-2026-12-22", "media", "falta que lo valide una persona"),
                                    ("123456", "alta", "validado por una persona")):
            req = {"id": "r", "tema": "T", "requisito": "Registrar", "norma_ref": "N1", "cita": "texto", "validado_por": marca}
            hs, _ = parsear_cobertura(json.dumps({"cobertura": [{"id": "r", "estado": "falta"}]}), [req], "P")
            fila = construir_filas({}, {"hallazgos": [asdict(h) for h in hs]}, normas, _Referencias())[0]
            self.assertEqual((fila.confianza, fila.nivel), (nivel, 1))
            self.assertIn(texto, fila.confianza_motivo)


class ConfianzaFilaTest(unittest.TestCase):
    def test_reglas(self):
        from agents.poes_informe_html import calcular_confianza
        vigente = {"estado_vigencia": "vigente"}
        self.assertEqual(calcular_confianza("cita literal", vigente, True)[0], "alta")
        self.assertEqual(calcular_confianza("cita literal", vigente, False)[0], "media")
        self.assertEqual(calcular_confianza(None, vigente, True)[0], "baja")
        self.assertEqual(calcular_confianza("cita", None, True)[0], "baja")
        self.assertEqual(calcular_confianza("cita", {"estado_vigencia": "derogada"}, True)[0], "baja")


class AmbitoTest(unittest.TestCase):
    def test_requisito_de_recepcion_no_se_evalua_en_otro_procedimiento(self):
        from agents.poes_revision_ia import aplica_a_titulo
        req = {"tema": "Recepción", "requisito": "El POE de recepción debe indicar la revisión de los productos"}
        self.assertTrue(aplica_a_titulo(req, "RECEPCIÓN DE PRODUCTOS FARMACÉUTICOS"))
        self.assertFalse(aplica_a_titulo(req, "FUMIGACIÓN Y SANITIZACIÓN DEL ESTABLECIMIENTO"))
        general = {"tema": "Director Técnico", "requisito": "Funcionar bajo un único Director Técnico"}
        self.assertTrue(aplica_a_titulo(general, "FUMIGACIÓN"))


class ResumenChatTest(unittest.TestCase):
    def test_resumen_separa_respaldadas_de_sugerencias(self):
        from agents.poes_revision_ia import Hallazgo, ReporteIA
        from scripts.poes_revisar_confirmados import _resumen_chat
        rep = ReporteIA(hallazgos=[
            Hallazgo("P", "falta", "alta", "Falta registrar temperatura", "N1", cita="texto", pagina=5, origen="requisito_validado"),
            Hallazgo("P", "falta", "alta", "Opinion sin cita", "N1"),
        ])
        txt = _resumen_chat(rep)
        self.assertIn("1</b> observaciones respaldadas", txt)
        self.assertIn("1 sugerencias opcionales", txt)
        self.assertIn("pág. 5", txt)

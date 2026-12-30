import json
import unittest

from agents.poes_costo import Tarifa, cotizar
from agents.poes_revision_ia import formatear_reporte_ia, parsear_hallazgos, revisar_poes
from agents.poes_analisis import analizar_poes

P = lambda n, k, t, tit: f"POE-B N° {n:03d}\nPÁG: {k} de {t}\n{tit}\n" + "paso del procedimiento " * 10
PAGINAS = [P(1, 1, 1, "RECEPCIÓN DE PRODUCTOS FARMACÉUTICOS"), P(2, 1, 1, "LIMPIEZA DEL ESTABLECIMIENTO")]
NORMAS = [{"document_key": "RM-132-2015", "titulo": "BPA", "extracto": "texto", "estado_vigencia": "vigente"}]


class RevisionIaTest(unittest.TestCase):
    def test_descarta_hallazgos_sin_norma_del_contexto(self):
        resp = json.dumps({"hallazgos": [
            {"tipo": "falta", "severidad": "alta", "descripcion": "Falta X", "norma_ref": "RM-132-2015"},
            {"tipo": "falta", "severidad": "alta", "descripcion": "Inventada", "norma_ref": "LEY-999"},
            {"tipo": "otro", "severidad": "alta", "descripcion": "Tipo raro", "norma_ref": "RM-132-2015"},
        ]})
        h, d = parsear_hallazgos(resp, {"RM-132-2015"}, "P")
        self.assertEqual((len(h), d), (1, 2))
        self.assertEqual(parsear_hallazgos("no json", {"a"}, "P"), ([], 0))

    def test_flujo_completo_con_llm_falso(self):
        r = analizar_poes(PAGINAS, {})
        llamadas = []

        def llm(system, user):
            llamadas.append(user)
            return json.dumps({"hallazgos": [{"tipo": "desactualizado", "severidad": "media",
                                              "descripcion": "Cita norma anterior", "norma_ref": "RM-132-2015"}]})

        rep = revisar_poes(PAGINAS, r.procedimientos, lambda t: NORMAS, llm, normas_recientes=lambda: NORMAS)
        self.assertEqual(len(llamadas), 3)  # 2 procedimientos + faltantes
        self.assertEqual(len(rep.hallazgos), 3)
        self.assertIn("RECEPCIÓN", rep.hallazgos[0].procedimiento)
        self.assertIn("Orientativo", formatear_reporte_ia(rep))

    def test_sin_normas_o_con_error_no_tumba_la_revision(self):
        r = analizar_poes(PAGINAS, {})

        def llm(s, u):
            raise TimeoutError()

        rep = revisar_poes(PAGINAS, r.procedimientos, lambda t: NORMAS if "LIMPIEZA" not in t else [], llm)
        self.assertEqual(len(rep.errores), 2)
        self.assertEqual(rep.hallazgos, [])


class CostoTest(unittest.TestCase):
    def test_cotizacion_crece_con_paginas_y_respeta_minimo(self):
        t = Tarifa(0.3, 1.2, 3.8, 50.0, 1.0)
        chico = cotizar(["x" * 500], 1, t)
        grande = cotizar(["x" * 3000] * 140, 17, t)
        self.assertGreaterEqual(chico.precio_pen, 1.0)
        self.assertGreater(grande.precio_pen, chico.precio_pen)
        self.assertGreater(grande.tokens_entrada, 140 * 900)
        self.assertEqual(grande.precio_pen % 0.5, 0)


class CitaYArticuloTest(unittest.TestCase):
    EXTRACTO = "Artículo 12°.- Los POE deben ser aprobados por el Director Técnico del establecimiento farmacéutico."

    def _resp(self, **extra):
        item = {"tipo": "inconsistente", "severidad": "alta", "descripcion": "x", "norma_ref": "RM-1"}
        item.update(extra)
        return json.dumps({"hallazgos": [item]})

    def test_cita_y_articulo_verificados_se_conservan(self):
        h, _ = parsear_hallazgos(
            self._resp(articulo="Art. 12", cita="Los POE deben ser aprobados por el Director Técnico"),
            {"RM-1"}, "P", {"RM-1": self.EXTRACTO},
        )
        self.assertEqual(h[0].articulo, "Art. 12")
        self.assertIn("Director Técnico", h[0].cita)

    def test_cita_inventada_se_descarta_pero_el_hallazgo_queda(self):
        h, d = parsear_hallazgos(
            self._resp(articulo="Art. 99", cita="Esta frase no existe en la norma entregada"),
            {"RM-1"}, "P", {"RM-1": self.EXTRACTO},
        )
        self.assertEqual(len(h), 1)
        self.assertIsNone(h[0].cita)
        self.assertIsNone(h[0].articulo)  # el 99 no aparece en el extracto

    def test_sin_extractos_no_se_confia_en_el_modelo(self):
        h, _ = parsear_hallazgos(self._resp(articulo="Art. 12", cita="Los POE deben ser aprobados"), {"RM-1"}, "P")
        self.assertIsNone(h[0].articulo)
        self.assertIsNone(h[0].cita)

    def test_articulo_sin_palabra_clave_no_se_acepta(self):
        h, _ = parsear_hallazgos(
            self._resp(articulo="12", cita="Los POE deben ser aprobados por el Director Técnico"),
            {"RM-1"}, "P", {"RM-1": self.EXTRACTO},
        )
        self.assertIsNone(h[0].articulo)
        self.assertIsNotNone(h[0].cita)


if __name__ == "__main__":
    unittest.main()


class GuiaDeLevantamientoTest(unittest.TestCase):
    RESP = (
        '{"hallazgos":[{"tipo":"falta","severidad":"alta","descripcion":"No registra la temperatura",'
        '"norma_ref":"RM-1","pagina":%s,"en_poes":"El POE solo dice revisar el producto",'
        '"accion":"Agregar el registro diario de temperatura","texto_sugerido":"Registrar la temperatura dos veces al dia",'
        '"evidencia":["Registro de temperatura","Certificado de calibracion",""," ","Acta de capacitacion","Cuarto documento"]}]}'
    )

    def test_guarda_guia_y_limita_evidencia(self):
        h, _ = parsear_hallazgos(self.RESP % 21, {"RM-1"}, "RECEPCION", {"RM-1": ""}, rango_paginas=(20, 24))
        self.assertEqual(h[0].pagina, 21)
        self.assertEqual(h[0].accion, "Agregar el registro diario de temperatura")
        self.assertEqual(h[0].evidencia, ["Registro de temperatura", "Certificado de calibracion", "Acta de capacitacion"])

    def test_la_redaccion_propuesta_no_se_corta(self):
        # La IA se pasa de los 350 caracteres pedidos; a 400 el texto quedaba sin final.
        largo = "El Director Tecnico registra cada ocurrencia. " * 14 + "Fin."
        h, _ = parsear_hallazgos(
            (self.RESP % 21).replace("Registrar la temperatura dos veces al dia", largo)
            .replace("Agregar el registro diario de temperatura", largo),
            {"RM-1"}, "RECEPCION", {"RM-1": ""}, rango_paginas=(20, 24),
        )
        self.assertEqual(h[0].texto_sugerido, largo)
        self.assertEqual(h[0].accion, largo)

    def test_pagina_fuera_del_procedimiento_se_descarta(self):
        h, _ = parsear_hallazgos(self.RESP % 99, {"RM-1"}, "RECEPCION", {"RM-1": ""}, rango_paginas=(20, 24))
        self.assertIsNone(h[0].pagina)
        h, _ = parsear_hallazgos(self.RESP % '"x"', {"RM-1"}, "RECEPCION", {"RM-1": ""})
        self.assertIsNone(h[0].pagina)

    def test_texto_con_paginas_marca_cada_pagina(self):
        from agents.poes_analisis import ProcedimientoPoes
        from agents.poes_revision_ia import texto_con_paginas
        proc = ProcedimientoPoes(numero=1, pagina_inicio=2, paginas_fisicas=2)
        txt = texto_con_paginas(["uno", "dos", "tres", "cuatro"], proc)
        self.assertIn("[[Página 2]]\ndos", txt)
        self.assertIn("[[Página 3]]\ntres", txt)
        self.assertNotIn("cuatro", txt)


class TextoActualVerificadoTest(unittest.TestCase):
    PAGINAS = {20: "Introduccion del procedimiento.", 21: "La aprobacion de los POE corresponde al propietario del establecimiento."}

    def _resp(self, actual, pagina=20):
        return json.dumps({"hallazgos": [{"tipo": "inconsistente", "severidad": "alta", "descripcion": "Aprobacion",
                                           "norma_ref": "RM-1", "pagina": pagina, "texto_actual": actual,
                                           "texto_sugerido": "Aprobados por el Director Tecnico"}]})

    def test_frase_literal_fija_la_pagina_real(self):
        h, _ = parsear_hallazgos(self._resp("la aprobación de los POE corresponde al PROPIETARIO del establecimiento"),
                                 {"RM-1"}, "X", {"RM-1": ""}, rango_paginas=(20, 21), textos_paginas=self.PAGINAS)
        self.assertEqual(h[0].pagina, 21)  # la del modelo (20) se corrige con la pagina donde esta la frase
        self.assertIn("propietario", h[0].texto_actual.lower())

    def test_frase_inventada_se_descarta(self):
        h, _ = parsear_hallazgos(self._resp("El gerente firma todos los documentos de calidad"),
                                 {"RM-1"}, "X", {"RM-1": ""}, rango_paginas=(20, 21), textos_paginas=self.PAGINAS)
        self.assertIsNone(h[0].texto_actual)
        self.assertEqual(h[0].pagina, 20)  # se conserva la pagina valida del modelo

    def test_frase_corta_no_se_acepta(self):
        h, _ = parsear_hallazgos(self._resp("POE"), {"RM-1"}, "X", {"RM-1": ""}, rango_paginas=(20, 21), textos_paginas=self.PAGINAS)
        self.assertIsNone(h[0].texto_actual)

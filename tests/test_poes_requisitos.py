import json
import unittest

from agents.poes_requisitos import MIN_CHARS_NORMA, Requisito, es_definicion_o_titulo, extraer_requisitos, parsear_requisitos

PAG = {
    1: "Artículo 12.- Los establecimientos deben registrar la temperatura del refrigerador dos veces al día. " + "relleno " * 400,
    2: "Artículo 13.- El personal debe recibir capacitación anual documentada sobre buenas prácticas. " + "relleno " * 400,
}


def _resp(*items):
    return json.dumps({"requisitos": list(items)})


class ParsearRequisitosTest(unittest.TestCase):
    def test_acepta_cita_literal_y_fija_la_pagina_de_la_norma(self):
        r, d = parsear_requisitos(_resp({
            "tema": "Temperatura", "requisito": "El POE debe describir el registro diario de temperatura.",
            "articulo": "Artículo 12", "cita": "deben registrar la temperatura del refrigerador dos veces al día",
        }), "DS-X", PAG, [1, 2])
        self.assertEqual((len(r), d), (1, 0))
        self.assertEqual(r[0].pagina_norma, 1)
        self.assertEqual(r[0].articulo, "Artículo 12")

    def test_cita_inventada_se_descarta(self):
        r, d = parsear_requisitos(_resp({
            "tema": "Frio", "requisito": "Debe haber un generador eléctrico.", "articulo": "Art. 99",
            "cita": "toda botica debe contar con un generador eléctrico de respaldo",
        }), "DS-X", PAG, [1, 2])
        self.assertEqual((r, d), ([], 1))

    def test_articulo_no_verificable_se_omite_pero_el_requisito_se_conserva(self):
        r, _ = parsear_requisitos(_resp({
            "tema": "Capacitación", "requisito": "Capacitar al personal cada año.", "articulo": "Artículo 77",
            "cita": "debe recibir capacitación anual documentada sobre buenas prácticas",
        }), "DS-X", PAG, [1, 2])
        self.assertIsNone(r[0].articulo)
        self.assertEqual(r[0].pagina_norma, 2)

    def test_respuesta_invalida_no_falla(self):
        self.assertEqual(parsear_requisitos("no es json", "DS-X", PAG, [1]), ([], 0))

    def test_solo_busca_en_las_paginas_candidatas(self):
        r, d = parsear_requisitos(_resp({
            "tema": "Temperatura", "requisito": "Registrar la temperatura.", "articulo": "",
            "cita": "deben registrar la temperatura del refrigerador dos veces al día",
        }), "DS-X", PAG, [2])
        self.assertEqual((r, d), ([], 1))


class ExtraerRequisitosTest(unittest.TestCase):
    def test_norma_sin_texto_suficiente_se_omite_y_no_llama_a_la_ia(self):
        llamadas = []
        res = extraer_requisitos("DS-014-2011-SA", {}, lambda s, u: llamadas.append(1) or "{}")
        self.assertEqual(llamadas, [])
        self.assertEqual(res.requisitos, [])
        self.assertIn("texto insuficiente", res.motivo_omitida)
        self.assertGreater(MIN_CHARS_NORMA, 0)

    def test_duplicados_se_unen_y_huella_es_estable(self):
        item = {"tema": "Temperatura", "requisito": "El POE debe describir el registro diario de temperatura.",
                "articulo": "", "cita": "deben registrar la temperatura del refrigerador dos veces al día"}
        res = extraer_requisitos("DS-X", PAG, lambda s, u: _resp(item, dict(item)))
        self.assertEqual(len(res.requisitos), 1)
        again = extraer_requisitos("DS-X", PAG, lambda s, u: _resp(item))
        self.assertEqual(res.requisitos[0].huella, again.requisitos[0].huella)
        self.assertEqual(res.requisitos[0].a_fila()["estado"], "borrador")

    def test_falla_de_la_ia_se_informa_sin_romper(self):
        def malo(s, u):
            raise RuntimeError("x")
        res = extraer_requisitos("DS-X", PAG, malo)
        self.assertIn("falló la IA", res.motivo_omitida)


class DefinicionTest(unittest.TestCase):
    def test_definiciones_y_titulos_se_descartan(self):
        for cita in (
            "Cámara de refrigeración. - Cuarto frío programado para mantener la temperatura entre 2°C y 8°C.",
            "Atención farmacéutica. - Actos del profesional Químico Farmacéutico para la mejora de la salud.",
            "Acción correctiva. - Acción tomada para eliminar la causa de una no conformidad detectada.",
            "INFRAESTRUCTURA Y EQUIPAMIENTO",
            "Documentación",
        ):
            self.assertTrue(es_definicion_o_titulo(cita), cita)

    def test_obligaciones_listas_de_poe_y_preguntas_se_conservan(self):
        for cita in (
            "El personal debe recibir capacitación anual documentada sobre buenas prácticas",
            "Procedimiento operativo estándar de inducción al personal nuevo y capacitación permanente.",
            "¿Se procede a trasladar al área de devoluciones los productos que no cumplan las características de calidad?",
            "Las funciones y responsabilidades del personal estén claramente especificadas en las descripciones de puestos",
        ):
            self.assertFalse(es_definicion_o_titulo(cita), cita)

    def test_definicion_se_descarta_al_parsear(self):
        paginas = {1: "Cámara de refrigeración. - Cuarto frío programado para mantener la temperatura entre dos y ocho grados. " + "relleno " * 400}
        resp = json.dumps({"requisitos": [{"tema": "Frío", "requisito": "Usar cámara de refrigeración.", "articulo": "",
                                           "cita": "Cámara de refrigeración. - Cuarto frío programado para mantener la temperatura entre dos y ocho grados"}]})
        self.assertEqual(parsear_requisitos(resp, "DS-X", paginas, [1]), ([], 1))


if __name__ == "__main__":
    unittest.main()

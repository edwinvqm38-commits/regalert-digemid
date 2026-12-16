import unittest
from datetime import datetime, timezone

from agents.poes_informe_html import construir_informe_html
from agents.poes_revision_ia import Hallazgo, parsear_hallazgos
from scripts.poes_integracion import nombre_archivo_informe

NORMAS = {
    "RM-1053-2020": {
        "titulo": "Resolución Ministerial N° 1053-2020/MINSA",
        "fecha_publicacion": "2020-12-01",
        "estado_vigencia": "vigente",
        "source_url": "https://www.digemid.minsa.gob.pe/ficha",
        "pdf_url": "https://www.digemid.minsa.gob.pe/rm1053.pdf",
    },
    "LEY-29459": {"titulo": "Ley 29459", "estado_vigencia": "vigente", "source_url": "javascript:alert(1)", "pdf_url": None},
    "DS-014-2011-SA": {"titulo": "DS 14-2011", "estado_vigencia": "modificada", "source_url": None, "pdf_url": None},
}


def _informe(**extra):
    base = dict(
        file_name="Manual <b>POES</b>.pdf",
        generado_en=datetime(2026, 12, 16, 19, 0, tzinfo=timezone.utc),
        reporte_mecanico={
            "incompletos": ["POE 002: trae 7 de 8 páginas"],
            "indice_inconsistente": [],
            "vigencia_vencida": ["Vigencia Hasta: 01-06-2022"],
            "normas": {
                "vigente": ["LEY 29459"],
                "modificada": ["DS 14-2011"],
                "derogada": ["RD 993-1999"],
                "no_esta_en_base": ["LEY 26842"],
            },
            "paginas_sin_texto": [],
            "avisos": [],
        },
        reporte_ia={
            "hallazgos": [
                {"procedimiento": "RECEPCIÓN", "tipo": "falta", "severidad": "alta",
                 "descripcion": "Falta <script>alert(1)</script> el registro", "norma_ref": "RM-1053-2020", "numero": 2, "pagina_inicio": 5},
                {"procedimiento": "Manual completo", "tipo": "falta", "severidad": "baja",
                 "descripcion": "Agregar farmacovigilancia", "norma_ref": "LEY-29459"},
            ],
            "descartados": 1,
            "errores": [],
        },
        procedimientos_meta=[{"numero": 2, "pagina_inicio": 5, "paginas_fisicas": 7}],
        procedimiento_titulos=["RECEPCIÓN"],
        normas=NORMAS,
    )
    base.update(extra)
    return construir_informe_html(**base)


class InformeHtmlTest(unittest.TestCase):
    def test_escapa_html_de_ia_y_del_usuario(self):
        doc = _informe()
        self.assertNotIn("<script>alert(1)</script>", doc)
        self.assertIn("&lt;script&gt;", doc)
        self.assertNotIn("<b>POES</b>.pdf", doc)

    def test_enlaces_a_normas_solo_http(self):
        doc = _informe()
        self.assertIn('href="https://www.digemid.minsa.gob.pe/rm1053.pdf"', doc)
        self.assertNotIn("javascript:", doc)

    def test_plan_agrupado_por_norma_con_vigencia_y_prioridad(self):
        doc = _informe()
        self.assertIn("Plan de actualización por norma", doc)
        self.assertIn("Resolución Ministerial N° 1053-2020/MINSA", doc)
        self.assertLess(doc.index("sev-alta"), doc.index('class="hallazgo sev-baja"'))

    def test_normas_citadas_derogada_y_no_en_base(self):
        doc = _informe()
        self.assertIn("Reemplaza esta cita", doc)
        self.assertIn("RD 993-1999", doc)
        self.assertIn("google.com/search?q=LEY+26842", doc)

    def test_marca_procedimiento_incompleto_y_ancla(self):
        doc = _informe()
        self.assertIn('id="poe-2"', doc)
        self.assertIn('href="#poe-2"', doc)
        self.assertIn("Páginas incompletas", doc)

    def test_etiquetas_normalizadas_ds_rm_rd_resuelven_a_la_base(self):
        doc = _informe()
        # DS 14-2011 esta en la base (DS-014-2011-SA): debe llevar su titulo, no el buscador
        self.assertIn("DS 14-2011 — DS 14-2011", doc)
        self.assertNotIn("google.com/search?q=DS+14-2011", doc)

    def test_revision_ia_fallida_no_se_presenta_como_limpia(self):
        doc = _informe(reporte_ia={"hallazgos": [], "descartados": 0, "errores": ["RECEPCIÓN: falló la IA (RuntimeError)"]})
        self.assertIn("Revisión con IA incompleta", doc)
        self.assertNotIn("No se encontraron observaciones", doc)

    def test_sin_reporte_ia_no_falla(self):
        doc = _informe(reporte_ia=None, reporte_mecanico=None, procedimientos_meta=None, procedimiento_titulos=None)
        self.assertIn("La revisión con IA no devolvió observaciones", doc)

    def test_hallazgo_guarda_numero_de_procedimiento(self):
        h, _ = parsear_hallazgos('{"hallazgos":[{"tipo":"falta","severidad":"alta","descripcion":"x","norma_ref":"A"}]}', {"A"}, "T")
        self.assertIsInstance(h[0], Hallazgo)
        self.assertIsNone(h[0].numero)

    def test_nombre_archivo_ascii(self):
        self.assertEqual(nombre_archivo_informe("Manual de Almacén.pdf"), "Informe-POES-Manual-de-Almac-n.html")
        self.assertEqual(nombre_archivo_informe(""), "Informe-POES-poes.html")


if __name__ == "__main__":
    unittest.main()

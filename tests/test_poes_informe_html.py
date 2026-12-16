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
        "pdf_url": "https://www.digemid.minsa.gob.pe/Archivos/Normatividad/2020/RM_1053-2020-MINSA.pdf",
    },
    "LEY-29459": {"titulo": "Ley 29459", "estado_vigencia": "vigente", "source_url": "javascript:alert(1)", "pdf_url": None},
    "DS-014-2011-SA": {"titulo": "DS 14-2011", "estado_vigencia": "modificada", "source_url": "https://www.digemid.minsa.gob.pe/ds14", "pdf_url": None},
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
                 "descripcion": "El POE no describe el registro de la temperatura (<5 °C) <script>alert(1)</script>", "norma_ref": "RM-1053-2020", "numero": 2, "pagina_inicio": 5},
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
        self.assertIn('href="https://www.digemid.minsa.gob.pe/Archivos/Normatividad/2020/RM_1053-2020-MINSA.pdf"', doc)
        self.assertNotIn("javascript:", doc)

    def test_checklist_con_codigos_y_tres_estados(self):
        doc = _informe()
        self.assertIn("Checklist de levantamiento de observaciones", doc)
        for cod in ("A-01", "N-01", "E-01"):
            self.assertIn(f'id="obs-{cod}"', doc)
        for estado in ("Levantada", "Por confirmar", "No aplica"):
            self.assertIn(estado, doc)

    def test_anexo_imprime_la_url_en_texto_y_numera_referencias(self):
        doc = _informe()
        self.assertIn('href="#ref-1"', doc)
        self.assertIn('id="ref-1"', doc)
        self.assertIn('<span class="url">https://www.digemid.minsa.gob.pe/Archivos/Normatividad/2020/RM_1053-2020-MINSA.pdf</span>', doc)

    def test_enlace_que_no_abre_se_oculta(self):
        doc = _informe(enlaces_ok={"https://www.digemid.minsa.gob.pe/Archivos/Normatividad/2020/RM_1053-2020-MINSA.pdf": False})
        self.assertNotIn("RM_1053-2020-MINSA.pdf", doc)
        self.assertIn("https://www.digemid.minsa.gob.pe/ficha", doc)

    def test_estado_general_rojo_con_derogada_o_alta(self):
        self.assertIn("REQUIERE ACTUALIZACIÓN", _informe())

    def test_estado_general_verde_sin_observaciones(self):
        doc = _informe(reporte_ia={"hallazgos": [], "descartados": 0, "errores": []}, reporte_mecanico={"normas": {"vigente": ["LEY 29459"]}})
        self.assertIn("SIN OBSERVACIONES RELEVANTES", doc)

    def test_bloque_de_firma_y_pie_de_impresion(self):
        doc = _informe()
        self.assertIn("Revisado por (Director Técnico)", doc)
        self.assertIn("pie-impresion", doc)
        self.assertIn("size:A4", doc)

    def test_normas_citadas_derogada_y_no_en_base(self):
        doc = _informe()
        self.assertIn("Reemplazar la cita por la norma que la sustituye", doc)
        self.assertIn("RD 993-1999", doc)
        self.assertIn("google.com/search?q=LEY+26842", doc)

    def test_agrupa_por_procedimiento_y_marca_paginas_faltantes(self):
        doc = _informe()
        self.assertIn("POE 002 — RECEPCIÓN · desde la pág. 5", doc)
        self.assertIn("Páginas faltantes", doc)

    def test_etiquetas_normalizadas_ds_rm_rd_resuelven_a_la_base(self):
        doc = _informe()
        # DS 14-2011 esta en la base (DS-014-2011-SA): debe llevar su titulo, no el buscador
        self.assertIn("<b>DS 14-2011</b>", doc)
        self.assertNotIn("google.com/search?q=DS+14-2011", doc)

    def test_revision_ia_fallida_no_se_presenta_como_limpia(self):
        doc = _informe(reporte_ia={"hallazgos": [], "descartados": 0, "errores": ["RECEPCIÓN: falló la IA (RuntimeError)"]})
        self.assertIn("Revisión con IA incompleta", doc)
        self.assertNotIn("No se encontraron observaciones", doc)

    def test_sin_reporte_ia_no_falla(self):
        doc = _informe(reporte_ia=None, reporte_mecanico=None, procedimientos_meta=None, procedimiento_titulos=None)
        self.assertIn("Sin observaciones", doc)

    def test_hallazgo_guarda_numero_de_procedimiento(self):
        h, _ = parsear_hallazgos('{"hallazgos":[{"tipo":"falta","severidad":"alta","descripcion":"x","norma_ref":"A"}]}', {"A"}, "T")
        self.assertIsInstance(h[0], Hallazgo)
        self.assertIsNone(h[0].numero)

    def test_nombre_archivo_ascii(self):
        self.assertEqual(nombre_archivo_informe("Manual de Almacén.pdf"), "Informe-POES-Manual-de-Almac-n.html")
        self.assertEqual(nombre_archivo_informe(""), "Informe-POES-poes.html")


if __name__ == "__main__":
    unittest.main()

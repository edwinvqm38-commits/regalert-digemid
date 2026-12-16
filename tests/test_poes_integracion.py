import sys
import unittest
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

from agents.poes_analisis import ProcedimientoPoes  # noqa: E402
from scripts.poes_revisar_confirmados import (  # noqa: E402
    MAX_TELEGRAM_CHARS,
    _mensaje_resultado,
    _procedimientos_desde_meta,
)


class ProcedimientosDesdeMetaTest(unittest.TestCase):
    def test_reconstruye_procedimientopoes_desde_jsonb(self):
        meta = [
            {"numero": 1, "pagina_inicio": 1, "paginas_fisicas": 3, "paginas_declaradas": 3},
            {"numero": 2, "pagina_inicio": 4, "paginas_fisicas": 2, "paginas_declaradas": None},
        ]

        procs = _procedimientos_desde_meta(meta)

        self.assertEqual(procs, [
            ProcedimientoPoes(numero=1, pagina_inicio=1, paginas_fisicas=3, paginas_declaradas=3),
            ProcedimientoPoes(numero=2, pagina_inicio=4, paginas_fisicas=2, paginas_declaradas=None),
        ])

    def test_lista_vacia_no_falla(self):
        self.assertEqual(_procedimientos_desde_meta([]), [])


class MensajeResultadoTest(unittest.TestCase):
    def test_texto_corto_no_se_trunca(self):
        texto = "Todo en orden."
        self.assertEqual(_mensaje_resultado(texto), f"<b>Revisión con IA de tu POES</b>\n\n{texto}")

    def test_texto_largo_se_trunca_con_aviso(self):
        texto = "x" * (MAX_TELEGRAM_CHARS + 500)

        mensaje = _mensaje_resultado(texto)

        self.assertIn("x" * MAX_TELEGRAM_CHARS, mensaje)
        self.assertNotIn("x" * (MAX_TELEGRAM_CHARS + 1), mensaje)
        self.assertIn("truncado", mensaje)

    def test_html_dinamico_se_escapa(self):
        mensaje = _mensaje_resultado("Procedimiento <area> & orden")

        self.assertIn("Procedimiento &lt;area&gt; &amp; orden", mensaje)
        self.assertNotIn("<area>", mensaje)

    def test_truncado_no_corta_una_entidad(self):
        texto = "x" * (MAX_TELEGRAM_CHARS - 2) + "&&&"

        mensaje = _mensaje_resultado(texto)

        self.assertNotRegex(mensaje, r"&[a-z#0-9]{0,8}\.\.\.")


class DesdeParaTest(unittest.TestCase):
    def setUp(self):
        from datetime import datetime, timezone
        from scripts.poes_detectar_impacto_normas_nuevas import desde_para
        self.desde_para = desde_para
        self.default = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def test_prefiere_la_marca_de_impacto(self):
        fila = {"impacto_revisado_hasta": "2026-12-10T14:00:00+00:00", "ultima_revision_ia_en": "2026-12-01T10:00:00+00:00"}
        self.assertEqual(self.desde_para(fila, self.default).day, 10)

    def test_cae_a_la_revision_con_ia(self):
        fila = {"impacto_revisado_hasta": None, "ultima_revision_ia_en": "2026-12-01T10:00:00Z"}
        self.assertEqual(self.desde_para(fila, self.default).day, 1)

    def test_sin_marcas_usa_la_ventana(self):
        self.assertEqual(self.desde_para({}, self.default), self.default)


if __name__ == "__main__":
    unittest.main()

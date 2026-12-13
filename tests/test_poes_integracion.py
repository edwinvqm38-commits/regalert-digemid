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


if __name__ == "__main__":
    unittest.main()

import sys
import unittest
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(RAIZ), str(RAIZ / "scripts")]

from scripts.extract_normativa_pdf_text_to_supabase import rebuild_layout_aware_text  # noqa: E402


class PalabrasPegadasTest(unittest.TestCase):
    def test_separa_palabras_aunque_esten_muy_juntas(self):
        palabras = ["Se", "debe", "contar", "en", "forma", "física"]
        izquierda, lefts = 100, []
        for palabra in palabras:
            lefts.append(izquierda)
            izquierda += len(palabra) * 10 + 5  # 5 px de separacion, letra de 30 px
        datos = {
            "text": palabras, "conf": [95] * 6, "left": lefts, "top": [50] * 6,
            "width": [len(p) * 10 for p in palabras], "height": [30] * 6,
        }

        self.assertEqual(rebuild_layout_aware_text(datos)["text_normalized"], "Se debe contar en forma física")


if __name__ == "__main__":
    unittest.main()

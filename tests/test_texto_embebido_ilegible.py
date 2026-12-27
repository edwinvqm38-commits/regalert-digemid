"""Un PDF con fuentes sin equivalencias no debe pasar como texto legible."""

import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

from agents import pdf_extract  # noqa: E402

LEGIBLE = "Artículo 1.- Declárase al Estado peruano en proceso de modernización."
CONTROL = "\x01\x02\x03\x04\x05 \x06\x07\x08 Lima, miércoles 30 de enero de 2002 \x01\x02\x03"
CID = "(cid:1)(cid:2)(cid:3) Lima, miércoles 30 de enero (cid:4)(cid:5)"


class TextoEmbebidoIlegible(unittest.TestCase):
    def test_puntaje(self):
        self.assertEqual(pdf_extract.quality_score(LEGIBLE), 1.0)
        self.assertLess(pdf_extract.quality_score(CONTROL), 0.5)
        self.assertLess(pdf_extract.quality_score(CID), 0.5)

    def test_un_control_suelto_no_descarta_el_texto(self):
        self.assertEqual(pdf_extract.quality_score(LEGIBLE + "\x02"), 1.0)

    def test_pagina_ilegible_se_lee_con_ocr(self):
        page = MagicMock()
        page.get_text.return_value = CONTROL
        tablas = {
            "tables": [], "possible_table": False, "table_quality_score": None,
            "layout_quality_score": None, "table_requires_review": False,
            "candidates": [], "regions": None,
        }
        with patch.object(pdf_extract, "es_pagina_en_blanco", return_value=False), \
             patch.object(pdf_extract, "_pdfplumber_page_text", return_value=CID), \
             patch.object(pdf_extract, "_ocr_page", return_value=(LEGIBLE, 0.9)), \
             patch.object(pdf_extract, "_detectar_tablas", return_value=tablas), \
             patch.object(pdf_extract, "posible_grafico", return_value=False):
            resultado = pdf_extract.extract_page("x.pdf", page, 0)
        self.assertTrue(resultado.ocr_used)
        self.assertEqual(resultado.text, LEGIBLE)


if __name__ == "__main__":
    unittest.main()

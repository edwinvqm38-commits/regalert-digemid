import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "agents"))
import pdf_extract  # noqa: E402


class HojaFalsa:
    def __init__(self, giro=0):
        self.giro = giro

    def rotate(self, grados, expand=False):
        return HojaFalsa(grados)


class CorregirGiroTest(unittest.TestCase):
    def _corregir(self, confianza, por_giro):
        with patch.object(pdf_extract, "pytesseract") as tesseract, \
             patch.object(pdf_extract, "_ocr_confianza", side_effect=lambda h, _psm: por_giro[h.giro]):
            tesseract.image_to_string.side_effect = lambda h, **_k: f"texto {h.giro}"
            resultado = pdf_extract._corregir_giro(HojaFalsa(), "original", confianza)
        return resultado, tesseract.image_to_string.call_count

    def test_lectura_buena_no_se_reintenta(self):
        self.assertEqual(self._corregir(0.92, {}), (("original", 0.92), 0))

    def test_hoja_de_cabeza_usa_la_orientacion_correcta(self):
        resultado, _ = self._corregir(0.35, {180: 0.9, 90: 0.3, 270: 0.31})
        self.assertEqual(resultado, ("texto 180", 0.9))

    def test_elige_la_mejor_de_las_orientaciones(self):
        resultado, _ = self._corregir(0.30, {180: 0.5, 90: 0.88, 270: 0.4})
        self.assertEqual(resultado, ("texto 90", 0.88))

    def test_hoja_borrosa_conserva_la_lectura_original(self):
        resultado, _ = self._corregir(0.55, {180: 0.6, 90: 0.4, 270: 0.4})
        self.assertEqual(resultado, ("original", 0.55))


if __name__ == "__main__":
    unittest.main()

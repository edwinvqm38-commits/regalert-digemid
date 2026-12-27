import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import verificar_normas_en_drive as verificar  # noqa: E402


class VerificarNormasEnDriveTests(unittest.TestCase):
    def setUp(self):
        self.items = {
            "n": {"name": "02_NORMATIVA", "parents": ["raiz"]},
            "k": {"name": "RM-1-2026", "parents": ["n"]},
            "o": {"name": "00_ORIGINAL", "parents": ["k"]},
            "a": {"name": "RM-1-2026__original.pdf", "parents": ["o"]},
            "suelto": {"name": "RM-1-2026__original.pdf", "parents": ["n"]},
        }

    def test_archivo_en_la_carpeta_de_su_norma(self):
        ruta = verificar.ruta_de("a", self.items)
        self.assertTrue(verificar.en_su_carpeta("RM-1-2026", ruta))
        self.assertFalse(verificar.en_su_carpeta("RM-2-2026", ruta))

    def test_archivo_suelto_o_borrado_queda_fuera(self):
        for archivo in ("suelto", "borrado"):
            ruta = verificar.ruta_de(archivo, self.items)
            self.assertFalse(verificar.en_su_carpeta("RM-1-2026", ruta))

    def test_alerta_en_la_carpeta_de_su_anio(self):
        ruta = ["DIGEMID", "01_ALERTAS", "2026", "ALERTA-100-2026", "00_ORIGINAL", "a.pdf"]
        self.assertTrue(verificar.alerta_en_su_carpeta("100-2026", "2026", ruta))
        self.assertFalse(verificar.alerta_en_su_carpeta("100-2026", "2025", ruta))
        self.assertFalse(verificar.alerta_en_su_carpeta("100-2026", "2026", ["DIGEMID", "a.pdf"]))

    def test_ordenar_solo_mueve_un_pdf_suelto_en_la_carpeta_de_su_norma(self):
        service = MagicMock()
        items = dict(self.items, k2={"name": "RM-2-2026", "parents": ["n"]},
                     b={"name": "RM-2-2026__oficial.pdf", "parents": ["k2"]})
        service.files.return_value.update.return_value.execute.return_value = {
            "name": "RM-2-2026__oficial.pdf", "parents": ["o2"]}
        with patch.object(verificar, "drive_ensure_folder", return_value={"id": "o2"}):
            verificar.ordenar_norma(service, "RM-2-2026", "b", items)
            self.assertTrue(verificar.en_su_carpeta("RM-2-2026", verificar.ruta_de("b", items)))
            with self.assertRaises(ValueError):
                verificar.ordenar_norma(service, "RM-1-2026", "suelto", items)
        service.files.return_value.update.assert_called_once()


if __name__ == "__main__":
    unittest.main()

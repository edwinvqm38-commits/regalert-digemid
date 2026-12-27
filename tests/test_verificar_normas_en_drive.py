import sys
import unittest
from pathlib import Path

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


if __name__ == "__main__":
    unittest.main()

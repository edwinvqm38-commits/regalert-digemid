import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from buscar_normas_gobpe import fichas_que_coinciden  # noqa: E402

BASE = "/institucion/minsa/normas-legales/"


class FichasQueCoincidenTests(unittest.TestCase):
    def test_acepta_ceros_y_sin_repetir(self):
        pagina = f'<a href="{BASE}255694-016-2001-sa">a</a><a href="{BASE}255694-016-2001-sa">b</a>'
        self.assertEqual(fichas_que_coinciden(pagina, "16-2001-SA"), [f"{BASE}255694-016-2001-sa"])

    def test_no_confunde_numero_anio_ni_sector(self):
        pagina = "".join(
            f'<a href="{BASE}{ficha}">x</a>'
            for ficha in ("1-116-2001-sa", "2-016-2011-sa", "3-016-2001-ef")
        )
        self.assertEqual(fichas_que_coinciden(pagina, "016-2001-SA"), [])

    def test_ley_sin_anio(self):
        self.assertEqual(fichas_que_coinciden(f"{BASE}9-30681", "30681"), [f"{BASE}9-30681"])


if __name__ == "__main__":
    unittest.main()

import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import extract_normativa_pdf_text_to_supabase as extractor  # noqa: E402


class ConsultaConTope:
    """Imita la API: nunca devuelve mas de 1000 filas por consulta."""

    def __init__(self, total):
        self.filas = [{"id": f"p{n}", "page_number": n} for n in range(1, total + 1)]
        self.desde, self.hasta = 0, 999

    def table(self, _):
        return self

    select = eq = order = lambda self, *args, **kwargs: self

    def range(self, desde, hasta):
        self.desde, self.hasta = desde, min(hasta, desde + 999)
        return self

    def execute(self):
        return SimpleNamespace(data=self.filas[self.desde:self.hasta + 1])


class PaginasExistentesTests(unittest.TestCase):
    def test_encuentra_todas_las_paginas(self):
        for total in (0, 999, 1000, 1259):
            with self.subTest(total=total):
                paginas = extractor.get_existing_pages_by_asset(ConsultaConTope(total), "n", 1)
                self.assertEqual(sorted(paginas), list(range(1, total + 1)))


if __name__ == "__main__":
    unittest.main()

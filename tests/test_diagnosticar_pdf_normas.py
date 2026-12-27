import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from diagnosticar_pdf_normas import enlaces_pdf_de_ficha  # noqa: E402


class EnlacesPdfDeFichaTests(unittest.TestCase):
    def test_lista_los_pdf_completos_y_sin_repetir(self):
        url = "https://cdn.www.gob.pe/uploads/document/file/1/2_DS016.pdf20190110-x.pdf?v=1&amp;d=2"
        ficha = f'<a href="{url}">Descargar</a><a href="{url}">Ver</a><a href="/otra">x</a>'
        self.assertEqual(enlaces_pdf_de_ficha(ficha), [url.replace("&amp;", "&")])

    def test_ficha_sin_pdf(self):
        self.assertEqual(enlaces_pdf_de_ficha("<p>Sin archivos</p>"), [])


if __name__ == "__main__":
    unittest.main()

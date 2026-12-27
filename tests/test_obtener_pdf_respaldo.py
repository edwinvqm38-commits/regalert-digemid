import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import extract_normativa_text_simple as simple  # noqa: E402


def _error_403():
    return simple.PdfDownloadError(
        url="https://x/a.pdf", status_code=403, content_type="text/html", message="HTTP 403"
    )


class ObtenerPdfTests(unittest.TestCase):
    def setUp(self):
        carpeta = tempfile.TemporaryDirectory()
        self.addCleanup(carpeta.cleanup)
        self.destino = Path(carpeta.name) / "a.pdf"
        self.supabase = MagicMock()
        self.norma = {
            "document_key": "RM-1-2026",
            "pdf_url": "https://x/a.pdf",
            "file_storage_path": "normas/RM-1-2026/a.pdf",
        }

    def _descarga_storage(self, contenido):
        self.supabase.storage.from_.return_value.download.return_value = contenido

    def test_si_la_web_responde_no_toca_el_respaldo(self):
        with patch.object(simple, "download_pdf"):
            self.assertTrue(simple.obtener_pdf(self.supabase, self.norma, self.destino))
        self.supabase.storage.from_.assert_not_called()

    def test_si_la_web_niega_usa_la_copia(self):
        self._descarga_storage(b"%PDF-1.4 copia")
        with patch.object(simple, "download_pdf", side_effect=_error_403()):
            self.assertFalse(simple.obtener_pdf(self.supabase, self.norma, self.destino))
        self.assertEqual(self.destino.read_bytes(), b"%PDF-1.4 copia")

    def test_sin_copia_valida_conserva_el_error(self):
        self._descarga_storage(b"<html>")
        with patch.object(simple, "download_pdf", side_effect=_error_403()):
            with self.assertRaises(simple.PdfDownloadError):
                simple.obtener_pdf(self.supabase, self.norma, self.destino)
            self.norma["file_storage_path"] = None
            with self.assertRaises(simple.PdfDownloadError):
                simple.obtener_pdf(self.supabase, self.norma, self.destino)


if __name__ == "__main__":
    unittest.main()

import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from agents import pdf_alertas as pdf  # noqa: E402


def respuesta(codigo, contenido=b"%PDF-1", **cabeceras):
    r = MagicMock(status_code=codigo, content=contenido, headers=cabeceras)
    return r


class ObtenerPdfTests(unittest.TestCase):
    def setUp(self):
        self.destino = Path(tempfile.mkdtemp()) / "a" / "x.pdf"

    def test_con_copia_en_storage_no_se_pide_a_digemid(self):
        supabase = MagicMock()
        supabase.storage.from_.return_value.download.return_value = b"%PDF-copia"
        with patch.object(pdf.requests, "get", side_effect=AssertionError):
            pdf.obtener_pdf(supabase, {"file_storage_path": "alertas/1", "file_url": "u"}, self.destino, "ua")
        self.assertEqual(self.destino.read_bytes(), b"%PDF-copia")

    def test_sin_copia_se_descarga(self):
        with patch.object(pdf.requests, "get", return_value=respuesta(200)):
            pdf.obtener_pdf(MagicMock(), {"file_storage_path": None, "file_url": "u"}, self.destino, "ua")
        self.assertEqual(self.destino.read_bytes(), b"%PDF-1")

    def test_espera_larga_o_403_detienen_el_lote_sin_dormir(self):
        for r in (respuesta(429, **{"Retry-After": "600"}), respuesta(429, **{"Retry-After": "Sun, 27 Dec 2026 23:00:00 GMT"}), respuesta(403)):
            with patch.object(pdf.requests, "get", return_value=r) as get, patch.object(pdf.time, "sleep") as dormir:
                with self.assertRaises(pdf.DescargasLimitadas):
                    pdf.descargar_de_digemid("u", "ua")
            get.assert_called_once()
            dormir.assert_not_called()

    def test_espera_corta_reintenta(self):
        with patch.object(pdf.requests, "get", side_effect=[respuesta(429, **{"Retry-After": "5"}), respuesta(200)]), \
                patch.object(pdf.time, "sleep") as dormir:
            self.assertEqual(pdf.descargar_de_digemid("u", "ua"), b"%PDF-1")
        dormir.assert_called_once_with(5.0)


class PendientesTests(unittest.TestCase):
    def test_el_limite_se_aplica_despues_de_descartar_las_procesadas(self):
        supabase = MagicMock()
        consulta = supabase.table.return_value.select.return_value.in_
        consulta.side_effect = lambda _c, ids: MagicMock(
            execute=lambda: MagicMock(data=[{"document_id": i} for i in ids if i < 60]))
        docs = [{"id": i} for i in range(100)]
        self.assertEqual([d["id"] for d in pdf.documentos_sin_paginas(supabase, docs, "t", 3)], [60, 61, 62])


if __name__ == "__main__":
    unittest.main()

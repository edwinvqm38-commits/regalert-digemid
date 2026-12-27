import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import cargar_alertas_anteriores as cargar  # noqa: E402


def _http(estado):
    return requests.HTTPError(response=MagicMock(status_code=estado))


DETALLE = {
    "title": "ALERTA Nº 05-2026", "file_url": "https://x/ALERTA_05-26.pdf", "file_name": "ALERTA_05-26.pdf",
    "published_date": "2026-01-20", "published_date_display": "20/01/2026", "raw": {},
}


class CargarAlertasAnterioresTests(unittest.TestCase):
    def test_se_guarda_como_ya_notificada(self):
        fila = cargar.documento(5, 2026, {**DETALLE, "detail_url": "https://x/alerta-digemid-no-05-2026/"})
        self.assertEqual(fila["document_key"], "5-2026")
        self.assertTrue(fila["notified_at"])

    def test_no_acepta_otra_alerta_ni_una_pagina_sin_pdf(self):
        base = {**DETALLE, "detail_url": "https://x/a/"}
        for cambio in ({"title": "ALERTA Nº 06-2026"}, {"file_url": None}, {"published_date": None}):
            with self.assertRaises(ValueError):
                cargar.documento(5, 2026, {**base, **cambio})

    def test_prueba_las_dos_formas_del_numero_y_distingue_el_404(self):
        agente = MagicMock()
        agente.extract.side_effect = [_http(404), dict(DETALLE)]
        self.assertTrue(cargar.buscar_detalle(agente, 5, 2026)["detail_url"].endswith("no-5-2026/"))
        agente.extract.side_effect = _http(404)
        self.assertIsNone(cargar.buscar_detalle(agente, 5, 2026))

    def test_un_bloqueo_se_reintenta_y_no_se_toma_por_inexistente(self):
        agente = MagicMock()
        agente.extract.side_effect = _http(403)
        with patch.object(cargar.time, "sleep"), self.assertRaises(requests.HTTPError):
            cargar.buscar_detalle(agente, 5, 2026)
        self.assertEqual(agente.extract.call_count, 3)


if __name__ == "__main__":
    unittest.main()

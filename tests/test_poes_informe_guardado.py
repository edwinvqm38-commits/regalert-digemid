"""El informe se guarda para la web, pero un fallo al guardarlo nunca frena la entrega por Telegram."""
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from agents.poes_revision_ia import ReporteIA  # noqa: E402
from scripts import poes_integracion as integracion  # noqa: E402
from scripts import poes_revisar_confirmados as revisar  # noqa: E402

FILA = {"id": "p1", "chat_id": "7", "file_name": "m.pdf"}


class GuardarInformeTests(unittest.TestCase):
    def test_guarda_en_la_carpeta_del_dueno_y_registra_la_ruta(self):
        supabase = MagicMock()
        self.assertTrue(integracion.guardar_informe_pdf(supabase, FILA, b"%PDF"))
        supabase.storage.from_.assert_called_once_with("poes-usuarios")
        self.assertEqual(supabase.storage.from_.return_value.upload.call_args.args[0], "7/informes/p1.pdf")
        supabase.table.return_value.update.assert_called_once_with({"informe_path": "7/informes/p1.pdf"})

    def test_si_no_se_puede_guardar_igual_se_entrega(self):
        supabase = MagicMock()
        supabase.storage.from_.return_value.upload.side_effect = RuntimeError("sin espacio")
        with patch.object(revisar, "cargar_normas_detalle", return_value={}), \
                patch.object(revisar, "verificar_enlaces", return_value={}), \
                patch.object(revisar, "buscar_revision_anterior", return_value=None), \
                patch.object(revisar, "construir_informe_html", return_value="<html></html>"), \
                patch.object(revisar, "generar_pdf_informe", return_value=b"%PDF"), \
                patch.object(revisar, "enviar_mensaje_telegram_chat") as texto, \
                patch.object(revisar, "enviar_documento_telegram_chat", return_value=True) as enviar:
            revisar._entregar_informe(supabase, {**FILA, "_reporte_ia": ReporteIA()}, "texto")
        self.assertEqual(enviar.call_args_list[0].args[2], b"%PDF")
        texto.assert_not_called()


if __name__ == "__main__":
    unittest.main()

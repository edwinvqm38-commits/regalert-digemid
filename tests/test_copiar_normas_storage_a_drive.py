import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import copiar_normas_storage_a_drive as copia  # noqa: E402

PDF = b"%PDF-1.7 contenido"
NORMA = {"id": "n1", "document_key": "RM-1-2020", "file_storage_path": "normas/RM-1-2020/RM-1-2020.pdf"}


class CopiarNormaTest(unittest.TestCase):
    def setUp(self):
        self.supabase = MagicMock()
        self.supabase.storage.from_.return_value.download.return_value = PDF

    def _copiar(self, size, **opciones):
        carpetas = [{"id": "carpeta-norma"}, {"id": "carpeta-original"}]
        with patch.object(copia, "drive_ensure_folder", side_effect=carpetas), \
             patch.object(copia, "drive_upsert_pdf", return_value={"id": "archivo", "size": size}) as subir:
            copia.copiar_norma(self.supabase, MagicMock(), "raiz", NORMA, **opciones)
        return subir

    def test_registra_solo_los_datos_de_drive(self):
        subir = self._copiar(str(len(PDF)))
        self.assertEqual(subir.call_args.args[1:4], ("carpeta-original", "RM-1-2020__original.pdf", PDF))
        payload = self.supabase.table.return_value.update.call_args.args[0]
        self.assertEqual(
            set(payload), {"drive_file_id", "drive_file_url", "drive_folder_id", "updated_at"}
        )
        self.assertEqual(payload["drive_folder_id"], "carpeta-norma")

    def test_solo_actualiza_el_archivo_si_se_pide_reemplazar(self):
        self.assertIs(self._copiar(str(len(PDF))).call_args.args[5], False)
        self.assertIs(self._copiar(str(len(PDF)), reemplazar=True).call_args.args[5], True)

    def test_no_registra_una_copia_incompleta(self):
        with self.assertRaises(ValueError):
            self._copiar("3")
        self.supabase.table.return_value.update.assert_not_called()

    def test_rechaza_un_archivo_que_no_es_pdf(self):
        self.supabase.storage.from_.return_value.download.return_value = b"<html>"
        with self.assertRaises(ValueError):
            self._copiar("6")
        self.supabase.table.return_value.update.assert_not_called()


class NormasPorCopiarTest(unittest.TestCase):
    def test_omite_las_que_ya_tienen_original_en_drive(self):
        normas, assets = MagicMock(), MagicMock()
        for consulta in (normas, assets):
            for metodo in ("select", "is_", "order", "eq", "in_", "limit"):
                getattr(consulta, metodo).return_value = consulta
            consulta.not_.is_.return_value = consulta
        normas.execute.return_value.data = [{"id": "a"}, {"id": "b"}, {"id": "c"}]
        assets.execute.return_value.data = [{"norma_id": "b"}]
        supabase = MagicMock()
        supabase.table.side_effect = lambda t: normas if t == copia.NORMAS_TABLE else assets
        self.assertEqual([n["id"] for n in copia.normas_por_copiar(supabase, 1)], ["a"])
        self.assertEqual([n["id"] for n in copia.normas_por_copiar(supabase, 9)], ["a", "c"])
        normas.is_.assert_called_with("drive_file_id", "null")
        normas.is_.reset_mock()
        copia.normas_por_copiar(supabase, 9, ["RM-1-2020"], reemplazar=True)
        normas.is_.assert_not_called()

    def test_reemplazar_exige_indicar_las_normas(self):
        with patch.object(sys, "argv", ["x", "--apply", "--reemplazar"]), \
             patch.object(copia, "load_env"), patch.object(copia, "get_supabase") as cliente:
            with self.assertRaises(SystemExit):
                copia.main()
        cliente.assert_not_called()


if __name__ == "__main__":
    unittest.main()

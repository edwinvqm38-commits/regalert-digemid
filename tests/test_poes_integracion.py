import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

from agents.poes_analisis import ProcedimientoPoes  # noqa: E402
from scripts.poes_revisar_confirmados import (  # noqa: E402
    MAX_TELEGRAM_CHARS,
    _mensaje_resultado,
    _procedimientos_desde_meta,
)


class ProcedimientosDesdeMetaTest(unittest.TestCase):
    def test_reconstruye_procedimientopoes_desde_jsonb(self):
        meta = [
            {"numero": 1, "pagina_inicio": 1, "paginas_fisicas": 3, "paginas_declaradas": 3},
            {"numero": 2, "pagina_inicio": 4, "paginas_fisicas": 2, "paginas_declaradas": None},
        ]

        procs = _procedimientos_desde_meta(meta)

        self.assertEqual(procs, [
            ProcedimientoPoes(numero=1, pagina_inicio=1, paginas_fisicas=3, paginas_declaradas=3),
            ProcedimientoPoes(numero=2, pagina_inicio=4, paginas_fisicas=2, paginas_declaradas=None),
        ])

    def test_lista_vacia_no_falla(self):
        self.assertEqual(_procedimientos_desde_meta([]), [])


class MensajeResultadoTest(unittest.TestCase):
    def test_texto_corto_no_se_trunca(self):
        texto = "Todo en orden."
        self.assertEqual(_mensaje_resultado(texto), f"<b>Revisión con IA de tu POES</b>\n\n{texto}")

    def test_texto_largo_se_trunca_con_aviso(self):
        texto = "x" * (MAX_TELEGRAM_CHARS + 500)

        mensaje = _mensaje_resultado(texto)

        self.assertIn("x" * MAX_TELEGRAM_CHARS, mensaje)
        self.assertNotIn("x" * (MAX_TELEGRAM_CHARS + 1), mensaje)
        self.assertIn("truncado", mensaje)

    def test_html_dinamico_se_escapa(self):
        mensaje = _mensaje_resultado("Procedimiento <area> & orden")

        self.assertIn("Procedimiento &lt;area&gt; &amp; orden", mensaje)
        self.assertNotIn("<area>", mensaje)

    def test_truncado_no_corta_una_entidad(self):
        texto = "x" * (MAX_TELEGRAM_CHARS - 2) + "&&&"

        mensaje = _mensaje_resultado(texto)

        self.assertNotRegex(mensaje, r"&[a-z#0-9]{0,8}\.\.\.")


class DesdeParaTest(unittest.TestCase):
    def setUp(self):
        from datetime import datetime, timezone
        from scripts.poes_detectar_impacto_normas_nuevas import desde_para
        self.desde_para = desde_para
        self.default = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def test_prefiere_la_marca_de_impacto(self):
        fila = {"impacto_revisado_hasta": "2026-12-10T14:00:00+00:00", "ultima_revision_ia_en": "2026-12-01T10:00:00+00:00"}
        self.assertEqual(self.desde_para(fila, self.default).day, 10)

    def test_cae_a_la_revision_con_ia(self):
        fila = {"impacto_revisado_hasta": None, "ultima_revision_ia_en": "2026-12-01T10:00:00Z"}
        self.assertEqual(self.desde_para(fila, self.default).day, 1)

    def test_sin_marcas_usa_la_ventana(self):
        self.assertEqual(self.desde_para({}, self.default), self.default)


class BaseNombrePoesTest(unittest.TestCase):
    def test_versiones_y_copias_del_mismo_documento_coinciden(self):
        from scripts.poes_integracion import base_nombre_poes
        base = base_nombre_poes("Manual POES Botica.pdf")
        for variante in ("manual-poes-botica_v2.pdf", "Manual POES Botica (1).pdf", "Manual POES Botica final 2026-12-01.pdf",
                         "manual_poes_botica_compress.pdf", "MANUAL POES BOTICA rev 3.PDF"):
            self.assertEqual(base_nombre_poes(variante), base, variante)

    def test_documentos_distintos_no_coinciden(self):
        from scripts.poes_integracion import base_nombre_poes
        self.assertNotEqual(base_nombre_poes("Manual almacen.pdf"), base_nombre_poes("Manual botica.pdf"))

    def test_nombre_de_informe_pdf_y_html(self):
        from scripts.poes_integracion import nombre_archivo_informe
        self.assertEqual(nombre_archivo_informe("Manual de Almacén.pdf", "pdf"), "Informe-POES-Manual-de-Almac-n.pdf")


class RevisionAnteriorTest(unittest.TestCase):
    class _Q:
        def __init__(self, filas, fallar_con_avance=False):
            self.filas, self.fallar, self.sel = filas, fallar_con_avance, ""
        def table(self, _n): return self
        def select(self, sel): self.sel = sel; return self
        def eq(self, *_a): return self
        def neq(self, *_a): return self
        def order(self, *_a, **_k): return self
        def limit(self, _n): return self
        def execute(self):
            if self.fallar and "avance" in self.sel:
                raise RuntimeError("column avance does not exist")
            return type("R", (), {"data": self.filas})()

    FILAS = [
        {"id": "1", "file_name": "otro documento.pdf", "reporte_ia": {"x": 1}, "reporte_mecanico": {}, "ultima_revision_ia_en": "2026-12-02"},
        {"id": "2", "file_name": "Manual POES v1.pdf", "reporte_ia": {"hallazgos": []}, "reporte_mecanico": {}, "ultima_revision_ia_en": "2026-12-01", "avance": {"lev": ["A-01"]}},
    ]

    def test_encuentra_el_mismo_documento_y_trae_el_avance(self):
        from scripts.poes_integracion import buscar_revision_anterior
        r = buscar_revision_anterior(self._Q(self.FILAS), {"id": "9", "chat_id": "c", "file_name": "Manual POES v2.pdf"})
        self.assertEqual(r["avance"], {"lev": ["A-01"]})
        self.assertEqual(r["fecha"], "2026-12-01")

    def test_si_falta_la_columna_avance_reintenta_sin_ella(self):
        from scripts.poes_integracion import buscar_revision_anterior
        r = buscar_revision_anterior(self._Q(self.FILAS, fallar_con_avance=True), {"id": "9", "chat_id": "c", "file_name": "Manual POES v2.pdf"})
        self.assertIsNotNone(r)

    def test_no_compara_con_una_revision_que_no_leyo_nada(self):
        from scripts.poes_integracion import buscar_revision_anterior
        vacia = {**self.FILAS[1], "id": "3", "procedimientos_meta": []}
        r = buscar_revision_anterior(self._Q([vacia, self.FILAS[1]]), {"id": "9", "chat_id": "c", "file_name": "Manual POES v2.pdf"})
        self.assertEqual(r["id"], "2")

    def test_la_version_elegida_en_la_web_vale_aunque_cambie_el_nombre(self):
        from scripts.poes_integracion import buscar_revision_anterior
        r = buscar_revision_anterior(self._Q(self.FILAS), {"id": "9", "chat_id": "c", "file_name": "Manual POES v2.pdf", "anterior_id": "1"})
        self.assertEqual(r["id"], "1")

    def test_la_version_elegida_se_busca_aunque_no_este_entre_las_ultimas(self):
        from scripts.poes_integracion import buscar_revision_anterior
        supabase = MagicMock()
        cadena = supabase.table.return_value.select.return_value.eq.return_value.eq.return_value.neq.return_value
        cadena.order.return_value.limit.return_value.execute.return_value.data = [self.FILAS[1]]
        cadena.eq.return_value.execute.return_value.data = [self.FILAS[0]]
        r = buscar_revision_anterior(supabase, {"id": "9", "chat_id": "c", "file_name": "Manual POES v2.pdf", "anterior_id": self.FILAS[0]["id"]})
        self.assertEqual(r["id"], self.FILAS[0]["id"])
        cadena.eq.assert_called_once_with("id", self.FILAS[0]["id"])

    def test_sin_coincidencia_devuelve_none(self):
        from scripts.poes_integracion import buscar_revision_anterior
        self.assertIsNone(buscar_revision_anterior(self._Q(self.FILAS), {"id": "9", "chat_id": "c", "file_name": "Nada que ver.pdf"}))


class MismoContenidoTest(unittest.TestCase):
    def test_la_huella_ignora_espacios_y_cortes_de_pagina(self):
        from scripts.poes_integracion import huella_de_texto
        self.assertEqual(huella_de_texto(["Página 1\n uno", "dos"]), huella_de_texto(["Página  1 uno d", "os\t"]))
        self.assertNotEqual(huella_de_texto(["uno"]), huella_de_texto(["Uno"]))
        self.assertIsNone(huella_de_texto(["", " \n"]))

    def _buscar(self, filas, huella="h"):
        from scripts.poes_integracion import buscar_mismo_contenido
        supabase = MagicMock()
        cadena = supabase.table.return_value.select.return_value.eq.return_value.eq.return_value
        cadena.in_.return_value.neq.return_value.order.return_value.execute.return_value.data = filas
        return buscar_mismo_contenido(supabase, {"id": "9", "chat_id": "c"}, huella)

    def test_prefiere_el_revisado_y_descarta_el_que_no_leyo_nada(self):
        filas = [
            {"id": "1", "estado": "revisado", "procedimientos_meta": []},
            {"id": "2", "estado": "cotizado", "procedimientos_meta": [{}]},
            {"id": "3", "estado": "revisado", "procedimientos_meta": [{}]},
        ]
        self.assertEqual(self._buscar(filas)["id"], "3")
        self.assertIsNone(self._buscar(filas[:1]))
        self.assertIsNone(self._buscar(filas, huella=None))

    def test_el_boton_de_la_web_en_prueba_es_solo_del_administrador(self):
        from scripts.poes_integracion import boton_web
        with patch.dict("os.environ", {"TELEGRAM_CHAT_ID": "7", "TELEGRAM_ADMIN_CHAT_ID": ""}):
            with patch("pathlib.Path.read_text", return_value="export const EN_PRUEBA = true;"):
                self.assertEqual(boton_web("7", "p")[0][0]["callback_data"], "web:p")
                self.assertEqual(boton_web("8", "p"), [])
            with patch("pathlib.Path.read_text", return_value="export const EN_PRUEBA = false;"):
                self.assertEqual(len(boton_web("8", "p")), 1)


class NormasDeOtrosEstablecimientosTest(unittest.TestCase):
    def test_no_usa_normas_de_laboratorio_al_revisar_una_botica(self):
        from scripts.poes_integracion import buscar_normas_reales

        claves = ["DS-21-2018", "RM-506-2019", "DS-26-2019", "DS-014-2011-SA"]
        supabase = MagicMock()
        supabase.rpc.return_value.execute.return_value.data = [
            {"document_key": c, "title": c, "text_content": "texto"} for c in claves
        ]
        supabase.table.return_value.select.return_value.in_.return_value.execute.return_value.data = [
            {"document_key": "DS-014-2011-SA", "estado_vigencia": "derogada_parcialmente"}
        ]

        self.assertEqual([n["document_key"] for n in buscar_normas_reales(supabase, "registros")], ["DS-014-2011-SA"])


if __name__ == "__main__":
    unittest.main()

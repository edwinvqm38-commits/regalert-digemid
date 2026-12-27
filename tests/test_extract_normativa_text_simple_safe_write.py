from copy import deepcopy
from types import SimpleNamespace
import unittest

from scripts import extract_normativa_text_simple as simple


def extraction(number, text, quality=0.9, *, method="pymupdf", ocr_used=False):
    return SimpleNamespace(
        page_number=number,
        text=text,
        method=method,
        ocr_used=ocr_used,
        ocr_confidence=None,
        quality=quality,
        has_tables=False,
        posible_formula=False,
        posible_grafico=False,
        tables=None,
        text_quality_score=None,
        table_quality_score=None,
        layout_quality_score=None,
        possible_table=False,
        table_requires_review=False,
        table_diagnostics=None,
        table_region_summary=None,
        source_pdf_sha256=None,
    )


class Query:
    def __init__(self, db, table_name):
        self.db = db
        self.table_name = table_name
        self.action = "select"
        self.payload = None
        self.filters = {}

    def select(self, *_args):
        return self

    def insert(self, payload):
        self.action = "insert"
        self.payload = deepcopy(payload)
        return self

    def update(self, payload):
        self.action = "update"
        self.payload = deepcopy(payload)
        return self

    def eq(self, key, value):
        self.filters[key] = value
        return self

    def is_(self, *_args):
        return self

    def execute(self):
        if self.action == "select":
            if self.table_name == simple.ASSET_TABLE:
                return SimpleNamespace(data=deepcopy(self.db.assets))
            return SimpleNamespace(data=deepcopy(self.db.pages))
        if self.action == "insert":
            if self.db.fail_insert_page == self.payload.get("page_number"):
                raise RuntimeError("fallo de insert simulado")
            self.db.pages.append({"id": f"page-{len(self.db.pages) + 1}", **self.payload})
            self.db.actions.append("insert")
            return SimpleNamespace(data=[deepcopy(self.db.pages[-1])])
        if self.action == "update":
            if self.db.noop_updates:
                self.db.actions.append("update_noop")
                return SimpleNamespace(data=[])
            matched = []
            for row in self.db.pages:
                if row.get("id") == self.filters.get("id"):
                    row.update(self.payload)
                    matched.append(deepcopy(row))
            self.db.actions.append("update")
            return SimpleNamespace(data=matched)
        raise AssertionError(self.action)


class Database:
    def __init__(self, pages=None, *, assets=None, fail_insert_page=None, noop_updates=False):
        self.pages = deepcopy(pages or [])
        self.assets = deepcopy(assets or [])
        self.actions = []
        self.fail_insert_page = fail_insert_page
        self.noop_updates = noop_updates

    def table(self, name):
        return Query(self, name)


class TestExtractNormativaTextSimpleSafeWrite(unittest.TestCase):
    def test_rerun_updates_in_place_without_delete_or_duplicates(self):
        db = Database()
        pages = [extraction(1, "Artículo 1. Texto."), extraction(2, "Artículo 2. Texto.")]

        first = simple.write_pages(db, "norma-1", pages)
        second = simple.write_pages(db, "norma-1", pages)

        self.assertEqual(first["insertadas"], 2)
        self.assertEqual(second["preservadas"], 2)
        self.assertEqual(len(db.pages), 2)
        self.assertNotIn("delete", db.actions)
        self.assertTrue(second["persistence_verified"])

    def test_lower_quality_candidate_does_not_replace_valid_page(self):
        existing = {
            "id": "page-1",
            "page_number": 1,
            "text_raw": "Artículo 1. Texto confiable.",
            "text_normalized": "Artículo 1. Texto confiable.",
            "quality_score": 0.95,
            "revisado_manual": False,
            "extraction_method": "pymupdf",
        }
        db = Database([existing])

        stats = simple.write_pages(db, "norma-1", [extraction(1, "ruido", quality=0.1)])

        self.assertEqual(stats["preservadas"], 1)
        self.assertEqual(db.pages[0]["text_normalized"], existing["text_normalized"])
        self.assertEqual(db.actions, [])

    ANEXO = "Listado de sustancias modelantes conforme al reglamento vigente"
    RESOLUCION = "Visto el expediente, se aprueba mediante resolución ministerial"

    def _pagina(self, numero, texto, **extra):
        return {"id": f"page-{numero}", "page_number": numero, "text_raw": texto,
                "text_normalized": texto, "quality_score": 0.95, "revisado_manual": False,
                "extraction_method": "ocr_tesseract", **extra}

    def test_pdf_unido_reemplaza_la_pagina_que_cambio_de_lugar(self):
        db = Database([self._pagina(1, self.RESOLUCION), self._pagina(2, self.RESOLUCION)])
        nuevas = [extraction(1, self.ANEXO, quality=0.8), extraction(2, self.RESOLUCION, quality=0.8)]

        stats = simple.write_pages(db, "norma-1", nuevas, pdf_unido=True)

        self.assertEqual([p["text_normalized"] for p in db.pages], [self.ANEXO, self.RESOLUCION])
        self.assertEqual((stats["actualizadas"], stats["preservadas"]), (1, 1))

    def test_pdf_unido_conserva_la_mejor_lectura_de_la_misma_pagina(self):
        db = Database([self._pagina(1, self.ANEXO)])
        con_errores = self.ANEXO.replace("Listado", "Lístad0")

        stats = simple.write_pages(db, "norma-1", [extraction(1, con_errores, 0.8)], pdf_unido=True)

        self.assertEqual(stats["preservadas"], 1)
        self.assertEqual(db.pages[0]["text_normalized"], self.ANEXO)

    def test_pdf_unido_se_detiene_si_mueve_una_pagina_revisada(self):
        db = Database([self._pagina(1, self.ANEXO, revisado_manual=True)])

        with self.assertRaisesRegex(ValueError, "revisadas a mano: \\[1\\]"):
            simple.write_pages(
                db, "norma-1",
                [extraction(1, self.RESOLUCION), extraction(2, self.ANEXO)], pdf_unido=True,
            )
        self.assertEqual(db.actions, [])

    def test_pdf_unido_distingue_paginas_vecinas_de_un_mismo_listado(self):
        listas = [
            " ".join(f"{nombre} tableta {n} mg" for nombre in nombres)
            for n, nombres in ((5, ("aaa", "bbb", "ccc")), (5, ("ccc", "bbb", "aaa")), (5, ("bbb", "aaa", "ccc")))
        ]
        db = Database([self._pagina(1, listas[1]), self._pagina(2, listas[1])])

        simple.write_pages(
            db, "norma-1", [extraction(n, t, 0.8) for n, t in enumerate(listas, 1)], pdf_unido=True
        )

        self.assertEqual([p["text_normalized"] for p in db.pages], listas)

    def test_pdf_unido_conserva_un_formulario_transcrito_a_mano(self):
        db = Database([self._pagina(1, "Formulario: nombre, cargo, firma", revisado_manual=True)])

        simple.write_pages(db, "norma-1", [extraction(1, "FORMU ARIO n0mbre")], pdf_unido=True)

        self.assertEqual(db.pages[0]["text_normalized"], "Formulario: nombre, cargo, firma")

    def test_non_contiguous_preparation_fails_before_writes(self):
        db = Database()

        with self.assertRaisesRegex(ValueError, "incompleta"):
            simple.write_pages(db, "norma-1", [extraction(2, "Artículo 2.")])

        self.assertEqual(db.actions, [])

    def test_partial_persistence_is_not_reported_as_complete(self):
        db = Database(fail_insert_page=2)
        pages = [extraction(1, "Artículo 1."), extraction(2, "Artículo 2.")]

        with self.assertRaisesRegex(RuntimeError, "fallo de insert"):
            simple.write_pages(db, "norma-1", pages)

        self.assertEqual([row["page_number"] for row in db.pages], [1])

    def test_unexpected_stale_page_fails_reconciliation(self):
        stale = {
            "id": "page-3",
            "page_number": 3,
            "text_raw": "Página obsoleta",
            "text_normalized": "Página obsoleta",
            "quality_score": 0.8,
            "revisado_manual": False,
            "extraction_method": "pymupdf",
            "source_asset_id": None,
            "document_part": None,
        }
        db = Database([stale])

        with self.assertRaisesRegex(RuntimeError, r"sobrantes=\[3\]"):
            simple.write_pages(db, "norma-1", [extraction(1, "Artículo 1.")])

    def test_null_quality_good_text_is_preserved_conservatively(self):
        existing = {
            "id": "page-1",
            "page_number": 1,
            "text_raw": "Artículo 1. Texto normativo completo y coherente para evaluación.",
            "text_normalized": "Artículo 1. Texto normativo completo y coherente para evaluación.",
            "quality_score": None,
            "revisado_manual": False,
            "extraction_method": "pymupdf",
            "source_asset_id": None,
            "document_part": None,
        }
        db = Database([existing])

        stats = simple.write_pages(db, "norma-1", [extraction(1, "ruido", quality=0.1)])

        self.assertEqual(stats["preservadas"], 1)
        self.assertEqual(db.pages[0]["text_normalized"], existing["text_normalized"])

    def test_update_that_affects_no_rows_is_detected(self):
        existing = {
            "id": "page-1",
            "page_number": 1,
            "text_raw": "texto pobre",
            "text_normalized": "texto pobre",
            "quality_score": 0.1,
            "revisado_manual": False,
            "extraction_method": "pymupdf",
            "source_asset_id": None,
            "document_part": None,
        }
        db = Database([existing], noop_updates=True)

        with self.assertRaisesRegex(RuntimeError, "sin filas afectadas"):
            simple.write_pages(
                db,
                "norma-1",
                [extraction(1, "Artículo 1. Texto de mejor calidad.", quality=0.9)],
            )

    def test_asset_backed_document_must_use_canonical_writer(self):
        db = Database(assets=[{"id": 77, "asset_tipo": "pdf_original"}])

        with self.assertRaisesRegex(ValueError, "escritor canónico"):
            simple.write_pages(db, "norma-1", [extraction(1, "Artículo 1.")])

    def test_ocr_required_means_pending_not_ocr_was_used(self):
        completed = Database()
        completed_stats = simple.write_pages(
            completed,
            "norma-1",
            [
                extraction(
                    1,
                    "Artículo 1. Texto OCR útil.",
                    method="ocr_tesseract",
                    ocr_used=True,
                )
            ],
        )
        pending = Database()
        pending_stats = simple.write_pages(
            pending,
            "norma-2",
            [extraction(1, "", quality=0.0, method="pending_ocr")],
        )

        self.assertTrue(completed_stats["ocr_usado"])
        self.assertFalse(completed_stats["ocr_required"])
        self.assertFalse(pending_stats["ocr_usado"])
        self.assertTrue(pending_stats["ocr_required"])


if __name__ == "__main__":
    unittest.main()

import unittest
from datetime import date

from agents.poes_analisis import (
    analizar_poes,
    extraer_citas,
    formatear_reporte,
    normalizar_clave,
)


def pagina(poe: int, n: int, total: int, extra: str = "") -> str:
    return f"BOTICA X POE-B N° {poe:03d}\nPÁG: {n} de {total}\n{extra} " + "texto del procedimiento " * 5


INDICE = "LISTADO DE PROCEDIMIENTOS\nPOE- BF - 001 A\nPOE- BF - 002 B\nPOE- BF - 004 C\n"


class PoesAnalisisTest(unittest.TestCase):
    def test_normalizar_clave(self):
        self.assertEqual(normalizar_clave("DS-014-2011-SA"), ("DS", 14, 2011))
        self.assertEqual(normalizar_clave("LEY-29459"), ("LEY", 29459, None))
        self.assertEqual(normalizar_clave("NORM-LEY-29459-LEY-DE-LOS"), ("LEY", 29459, None))
        self.assertIsNone(normalizar_clave("XYZ"))

    def test_extraer_citas(self):
        t = "Decreto Supremo N° 014-2011-SA y la Ley N° 29459; R.M. N° 585-99-SA/DM"
        self.assertEqual(
            extraer_citas(t),
            [("DS", 14, 2011), ("LEY", 29459, None), ("RM", 585, 1999)],
        )

    def test_completitud_indice_vigencia_y_normas(self):
        paginas = [
            "portada " * 10,
            INDICE,
            pagina(1, 1, 2, "Vigencia Hasta: 01-06-2024 Decreto Supremo N° 014-2011-SA"),
            pagina(1, 2, 2),
            pagina(2, 1, 3, "Ley N° 26842"),
            pagina(2, 2, 3),
            pagina(3, 1, 1),
        ]
        catalogo = {"DS-014-2011-SA": "modificada"}
        r = analizar_poes(paginas, catalogo, hoy=date(2026, 11, 16))
        self.assertEqual([p.numero for p in r.procedimientos], [1, 2, 3])
        self.assertEqual(r.incompletos, ["POE 002: trae 2 de 3 páginas"])
        self.assertEqual(len(r.indice_inconsistente), 2)  # sobra 004 y falta 003
        self.assertIn("Vigencia Hasta: 01-06-2024", r.vigencia_vencida)
        self.assertEqual(r.normas["modificada"], ["DS 14-2011"])
        self.assertEqual(r.normas["no_esta_en_base"], ["LEY 26842"])
        self.assertIn("Orientativo", formatear_reporte(r))

    def test_paginas_sin_texto_bajan_la_lectura(self):
        r = analizar_poes(["", "x" * 100], {}, hoy=date(2026, 1, 1))
        self.assertEqual(r.paginas_sin_texto, [1])
        self.assertEqual(r.lectura_pct, 50.0)


if __name__ == "__main__":
    unittest.main()


class FormatoDistintoTest(unittest.TestCase):
    """Otro estilo de POES: 'PO-03', 'Página 2/4', fechas en texto, índice 'CONTENIDO'."""

    def test_formato_alterno(self):
        def pag(n, k, total, extra=""):
            return f"FARMACIA Y\nPO-{n:02d} Limpieza\nPágina {k}/{total}\n{extra} " + "contenido " * 20

        paginas = [
            "CONTENIDO\nPO-01 Recepción\nPO-02 Almacén\nPO-03 Limpieza\n" + "x" * 50,
            pag(1, 1, 1, "Vigente hasta: 15 de marzo de 2025 según Resolución Directoral N° 993-99-DG"),
            pag(2, 1, 2),
            pag(2, 2, 2),
            pag(3, 1, 3),
        ]
        r = analizar_poes(paginas, {}, hoy=date(2026, 11, 16))
        self.assertEqual([p.numero for p in r.procedimientos], [1, 2, 3])
        self.assertEqual(r.incompletos, ["POE 003: trae 1 de 3 páginas"])
        self.assertEqual(r.indice_inconsistente, [])
        self.assertEqual(r.vigencia_vencida, ["Vigente hasta: 15 de marzo de 2025"])
        self.assertIn(("RD", 993, 1999), extraer_citas("\n".join(paginas)))

    def test_estructura_irreconocible_se_avisa(self):
        r = analizar_poes(["texto libre sin codigos " * 10], {}, hoy=date(2026, 1, 1))
        self.assertTrue(r.avisos)


class ManualSinCodigosTest(unittest.TestCase):
    def test_divide_por_titulos_distintos(self):
        paginas = ["PROCEDIMIENTO DE RECEPCION\ntexto"] * 2 + ["PROCEDIMIENTO DE ALMACENAMIENTO\ntexto"] * 3
        r = analizar_poes(paginas, {})
        self.assertTrue(r.estructura_inferida)
        self.assertEqual([(p.pagina_inicio, p.paginas_fisicas) for p in r.procedimientos], [(1, 2), (3, 3)])
        self.assertTrue(all(p.inferido for p in r.procedimientos))

    def test_sin_titulos_usa_bloques_de_4_paginas(self):
        r = analizar_poes(["texto sin titulo " * 5] * 10, {})
        self.assertEqual([(p.pagina_inicio, p.paginas_fisicas) for p in r.procedimientos], [(1, 4), (5, 4), (9, 2)])

    def test_seccion_larga_se_parte_en_4(self):
        paginas = ["PROCEDIMIENTO A\nx"] * 9 + ["PROCEDIMIENTO B\nx"]
        r = analizar_poes(paginas, {})
        self.assertTrue(all(p.paginas_fisicas <= 4 for p in r.procedimientos))
        self.assertEqual(sum(p.paginas_fisicas for p in r.procedimientos), 10)

    def test_aviso_y_sin_falso_indice(self):
        r = analizar_poes(["PROCEDIMIENTO A\nx"] * 3 + ["PROCEDIMIENTO B\nx"] * 3, {})
        self.assertTrue(any("se dividió" in a for a in r.avisos))
        self.assertEqual(r.indice_inconsistente, [])

    def test_manual_con_codigos_no_se_infiere(self):
        paginas = [f"POE-BF-001\nPÁG: {i} de 2\ntexto " * 3 for i in (1, 2)]
        r = analizar_poes(paginas, {})
        self.assertFalse(r.estructura_inferida)
        self.assertFalse(any(p.inferido for p in r.procedimientos))

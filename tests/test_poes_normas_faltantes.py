import unittest

from agents.poes_normas_faltantes import marcar_cargadas, parsear_etiqueta, registrar_faltantes


class _Resp:
    def __init__(self, data):
        self.data = data


class _Consulta:
    def __init__(self, filas, accion=None, valores=None):
        self.filas, self.accion, self.valores, self.filtros = filas, accion, valores, []

    def select(self, *_):
        return self

    def eq(self, columna, valor):
        self.filtros.append((columna, valor))
        return self

    def insert(self, valores):
        self.accion, self.valores = "insert", valores
        return self

    def update(self, valores):
        self.accion, self.valores = "update", valores
        return self

    def _coinciden(self):
        return [f for f in self.filas if all(f.get(c) == v for c, v in self.filtros)]

    def execute(self):
        if self.accion == "insert":
            self.filas.append({"estado": "pendiente", **self.valores})
            return _Resp([self.valores])
        if self.accion == "update":
            for f in self._coinciden():
                f.update(self.valores)
            return _Resp([])
        return _Resp([dict(f) for f in self._coinciden()])


class _Supabase:
    def __init__(self, filas=None):
        self.filas = filas if filas is not None else []

    def table(self, _nombre):
        return _Consulta(self.filas)


class EtiquetaTest(unittest.TestCase):
    def test_parsea(self):
        self.assertEqual(parsear_etiqueta("DS 19-2001"), ("DS", 19, 2001))
        self.assertEqual(parsear_etiqueta("LEY 26842"), ("LEY", 26842, None))
        self.assertIsNone(parsear_etiqueta("cualquier cosa"))


class RegistrarFaltantesTest(unittest.TestCase):
    def test_nueva_y_repetida_suma_una_vez_por_poes(self):
        sb = _Supabase()
        self.assertEqual(registrar_faltantes(sb, "poes-1", ["LEY 26842", "DS 19-2001", "LEY 26842"]), 2)
        self.assertEqual(registrar_faltantes(sb, "poes-1", ["LEY 26842"]), 0)  # mismo POES reanalizado
        registrar_faltantes(sb, "poes-2", ["LEY 26842"])
        ley = next(f for f in sb.filas if f["etiqueta"] == "LEY 26842")
        self.assertEqual(ley["veces_citada"], 2)
        self.assertEqual(ley["poes_ids"], ["poes-1", "poes-2"])

    def test_descartada_no_vuelve_a_la_cola(self):
        sb = _Supabase([{"etiqueta": "DS 19-2001", "estado": "descartada", "poes_ids": [], "veces_citada": 1}])
        registrar_faltantes(sb, "poes-9", ["DS 19-2001"])
        self.assertEqual(sb.filas[0]["estado"], "descartada")
        self.assertEqual(sb.filas[0]["veces_citada"], 1)

    def test_etiqueta_invalida_se_ignora(self):
        sb = _Supabase()
        self.assertEqual(registrar_faltantes(sb, "p", ["texto raro"]), 0)
        self.assertEqual(sb.filas, [])


class MarcarCargadasTest(unittest.TestCase):
    def test_pasa_a_cargada_las_que_ya_estan_en_la_base(self):
        sb = _Supabase([
            {"etiqueta": "DS 19-2001", "estado": "pendiente"},
            {"etiqueta": "LEY 26842", "estado": "pendiente"},
        ])
        n = marcar_cargadas(sb, {"DS-019-2001-SA": "vigente", "LEY-29459": "vigente"})
        self.assertEqual(n, 1)
        ds = next(f for f in sb.filas if f["etiqueta"] == "DS 19-2001")
        self.assertEqual((ds["estado"], ds["document_key"]), ("cargada", "DS-019-2001-SA"))
        self.assertEqual(next(f for f in sb.filas if f["etiqueta"] == "LEY 26842")["estado"], "pendiente")


if __name__ == "__main__":
    unittest.main()

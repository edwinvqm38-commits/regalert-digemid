import re
import unittest
from datetime import datetime, timezone

from agents.poes_informe_html import codigos_a_huellas, construir_informe_html, nombre_legible
from agents.poes_revision_ia import Hallazgo, parsear_hallazgos
from scripts.poes_integracion import nombre_archivo_informe

NORMAS = {
    "RM-1053-2020": {
        "titulo": "Resolución Ministerial N° 1053-2020/MINSA",
        "fecha_publicacion": "2020-12-01",
        "estado_vigencia": "vigente",
        "source_url": "https://www.digemid.minsa.gob.pe/ficha",
        "pdf_url": "https://www.digemid.minsa.gob.pe/Archivos/Normatividad/2020/RM_1053-2020-MINSA.pdf",
    },
    "LEY-29459": {"titulo": "Ley 29459", "estado_vigencia": "vigente", "source_url": "javascript:alert(1)", "pdf_url": None},
    "DS-014-2011-SA": {"titulo": "DS 14-2011", "estado_vigencia": "modificada", "source_url": "https://www.digemid.minsa.gob.pe/ds14", "pdf_url": None},
}


def _informe(**extra):
    base = dict(
        file_name="Manual <b>POES</b>.pdf",
        generado_en=datetime(2026, 12, 16, 19, 0, tzinfo=timezone.utc),
        reporte_mecanico={
            "incompletos": ["POE 002: trae 7 de 8 páginas"],
            "indice_inconsistente": [],
            "vigencia_vencida": ["Vigencia Hasta: 01-06-2022"],
            "normas": {
                "vigente": ["LEY 29459"],
                "modificada": ["DS 14-2011"],
                "derogada": ["RD 993-1999"],
                "no_esta_en_base": ["LEY 26842"],
            },
            "paginas_sin_texto": [],
            "avisos": [],
        },
        reporte_ia={
            "hallazgos": [
                {"origen": "requisito_validado", "procedimiento": "RECEPCIÓN", "tipo": "falta", "severidad": "alta",
                 "descripcion": "El POE no describe el registro de la temperatura (<5 °C) <script>alert(1)</script>", "norma_ref": "RM-1053-2020", "numero": 2, "pagina_inicio": 5},
                {"origen": "requisito_validado", "procedimiento": "Manual completo", "tipo": "falta", "severidad": "baja",
                 "descripcion": "Agregar farmacovigilancia", "norma_ref": "LEY-29459"},
            ],
            "descartados": 1,
            "errores": [],
        },
        procedimientos_meta=[{"numero": 2, "pagina_inicio": 5, "paginas_fisicas": 7}],
        procedimiento_titulos=["RECEPCIÓN"],
        normas=NORMAS,
    )
    base.update(extra)
    return construir_informe_html(**base)


class InformeHtmlTest(unittest.TestCase):
    def test_escapa_html_de_ia_y_del_usuario(self):
        doc = _informe()
        self.assertNotIn("<script>alert(1)</script>", doc)
        self.assertIn("&lt;script&gt;", doc)
        self.assertNotIn("<b>POES</b>.pdf", doc)

    def test_enlaces_a_normas_solo_http(self):
        doc = _informe()
        self.assertIn('href="https://www.digemid.minsa.gob.pe/Archivos/Normatividad/2020/RM_1053-2020-MINSA.pdf"', doc)
        self.assertNotIn("javascript:", doc)

    def test_checklist_con_codigos_y_tres_estados(self):
        doc = _informe()
        self.assertIn("Observaciones respaldadas por la norma", doc)
        for cod in ("A-01", "N-01", "E-01"):
            self.assertIn(f'id="obs-{cod}"', doc)
        for estado in ("Levantada", "Por confirmar", "No aplica"):
            self.assertIn(estado, doc)

    def test_anexo_imprime_la_url_en_texto_y_numera_referencias(self):
        doc = _informe()
        self.assertIn('href="#ref-1"', doc)
        self.assertIn('id="ref-1"', doc)
        self.assertIn('<span class="url">https://www.digemid.minsa.gob.pe/Archivos/Normatividad/2020/RM_1053-2020-MINSA.pdf</span>', doc)

    def test_enlace_que_no_abre_se_oculta(self):
        doc = _informe(enlaces_ok={"https://www.digemid.minsa.gob.pe/Archivos/Normatividad/2020/RM_1053-2020-MINSA.pdf": False})
        self.assertNotIn("RM_1053-2020-MINSA.pdf", doc)
        self.assertIn("https://www.digemid.minsa.gob.pe/ficha", doc)

    def test_estado_general_rojo_con_derogada_o_alta(self):
        self.assertIn("REQUIERE ACTUALIZACIÓN", _informe())

    def test_estado_general_verde_sin_observaciones(self):
        doc = _informe(reporte_ia={"hallazgos": [], "descartados": 0, "errores": []}, reporte_mecanico={"normas": {"vigente": ["LEY 29459"]}})
        self.assertIn("SIN OBSERVACIONES RELEVANTES", doc)

    def test_bloque_de_firma_y_pie_de_impresion(self):
        doc = _informe()
        self.assertIn("Revisado por (Director Técnico)", doc)
        self.assertIn("@bottom-left", doc)
        self.assertIn("size:A4", doc)

    def test_normas_citadas_derogada_y_no_en_base(self):
        doc = _informe()
        self.assertIn("Reemplazar la cita por la norma que la sustituye", doc)
        self.assertIn("RD 993-1999", doc)
        self.assertIn("google.com/search?q=LEY+26842", doc)

    def test_agrupa_por_procedimiento_y_marca_paginas_faltantes(self):
        doc = _informe()
        self.assertIn("POE 002 — RECEPCIÓN · desde la pág. 5", doc)
        self.assertIn("Páginas faltantes", doc)

    def test_etiquetas_normalizadas_ds_rm_rd_resuelven_a_la_base(self):
        doc = _informe()
        # DS 14-2011 esta en la base (DS-014-2011-SA): debe llevar su titulo, no el buscador
        self.assertIn("<b>DS 14-2011</b>", doc)
        self.assertNotIn("google.com/search?q=DS+14-2011", doc)

    def test_revision_ia_fallida_no_se_presenta_como_limpia(self):
        doc = _informe(reporte_ia={"hallazgos": [], "descartados": 0, "errores": ["RECEPCIÓN: falló la IA (RuntimeError)"]})
        self.assertIn("Revisión con IA incompleta", doc)
        self.assertNotIn("No se encontraron observaciones", doc)

    def test_sin_reporte_ia_no_falla(self):
        doc = _informe(reporte_ia=None, reporte_mecanico=None, procedimientos_meta=None, procedimiento_titulos=None)
        self.assertIn("Sin observaciones", doc)

    def test_hallazgo_guarda_numero_de_procedimiento(self):
        h, _ = parsear_hallazgos('{"hallazgos":[{"tipo":"falta","severidad":"alta","descripcion":"x","norma_ref":"A"}]}', {"A"}, "T")
        self.assertIsInstance(h[0], Hallazgo)
        self.assertIsNone(h[0].numero)

    def test_nombre_archivo_ascii(self):
        self.assertEqual(nombre_archivo_informe("Manual de Almacén.pdf"), "Informe-POES-Manual-de-Almac-n.html")
        self.assertEqual(nombre_archivo_informe(""), "Informe-POES-poes.html")


def _h(numero, texto, sev="media", tipo="falta", ref="RM-1053-2020", **extra):
    base = {"origen": "requisito_validado", "procedimiento": f"P{numero}", "numero": numero, "pagina_inicio": numero * 5, "tipo": tipo,
            "severidad": sev, "descripcion": texto, "norma_ref": ref}
    base.update(extra)
    return base


MEC = {"total_paginas": 20, "normas": {}, "incompletos": [], "indice_inconsistente": [], "vigencia_vencida": [], "avisos": [], "paginas_sin_texto": []}


class AgrupacionYComparacionTest(unittest.TestCase):
    def _doc(self, hallazgos, **extra):
        return _informe(reporte_mecanico=MEC, reporte_ia={"hallazgos": hallazgos, "descartados": 0, "errores": []},
                        procedimientos_meta=[], procedimiento_titulos=[], **extra)

    def test_observacion_repetida_en_varios_poe_es_una_sola_fila(self):
        texto = "No describe la distribución de nuevas versiones al personal involucrado ni el registro correspondiente."
        doc = self._doc([_h(1, texto), _h(2, texto), _h(3, texto)])
        self.assertEqual(doc.count('class="fila '), 1)
        self.assertIn("Aplica a: POE 001, POE 002, POE 003", doc)
        self.assertIn("Observaciones que aplican a varios procedimientos", doc)

    def test_observaciones_distintas_no_se_unen(self):
        doc = self._doc([_h(1, "Falta el registro de temperatura del almacén."), _h(1, "La vigencia máxima de dos años contradice la norma.", tipo="desactualizado")])
        self.assertEqual(doc.count('class="fila '), 2)

    def test_cita_verificada_se_muestra_y_sin_ella_se_avisa(self):
        con = self._doc([_h(1, "Contradice la aprobación.", articulo="Art. 12", cita="Los POE deben ser aprobados por el Director Técnico")])
        self.assertIn("Art. 12", con)
        self.assertIn("«Los POE deben ser aprobados por el Director Técnico»", con)
        sin = self._doc([_h(1, "Contradice la aprobación.")])
        self.assertIn("Artículo no determinado con certeza", sin)

    def test_comparacion_resueltas_persistentes_y_nuevas(self):
        ant = {"fecha": "2026-11-01T10:00:00+00:00", "reporte_mecanico": MEC,
               "reporte_ia": {"hallazgos": [_h(1, "Falta A en el procedimiento uno."), _h(2, "Falta B resuelta después.", tipo="desactualizado")], "errores": []},
               "avance": {"lev": ["A-01"]}}
        doc = self._doc([_h(1, "Falta A en el procedimiento uno."), _h(3, "Falta C que es nueva en esta revisión.", tipo="inconsistente")], revision_anterior=ant)
        self.assertIn("Comparación con la revisión del 01/11/2026", doc)
        self.assertIn("<b>1</b> resueltas · <b>1</b> persisten · <b>1</b> nuevas", doc)
        self.assertIn("NUEVA", doc)
        self.assertIn("PERSISTE", doc)
        self.assertIn("La marcaste como levantada y sigue apareciendo", doc)

    def test_lo_levantado_en_la_web_cuenta_en_la_siguiente_revision(self):
        ant = {"fecha": "2026-11-01T10:00:00+00:00", "reporte_mecanico": MEC,
               "reporte_ia": {"hallazgos": [_h(1, "Falta A en el procedimiento uno."), _h(2, "Falta B en el dos.", tipo="desactualizado")], "errores": []}}
        actual = [_h(2, "Falta B en el dos.", tipo="desactualizado")]
        aviso = "La marcaste como levantada y sigue apareciendo"
        for web, esperado in (({"1": "levantada"}, True), ({"0": "levantada", "1": "por_confirmar", "9": "levantada"}, False)):
            doc = self._doc(actual, revision_anterior={**ant, "avance": {"web": web}})
            self.assertEqual(aviso in doc, esperado, web)

    def test_sin_revision_anterior_no_hay_comparacion(self):
        self.assertNotIn("Comparación con la revisión", self._doc([_h(1, "Falta A.")]))

    def test_codigos_a_huellas_es_determinista(self):
        ia = {"hallazgos": [_h(1, "Falta A."), _h(2, "Otra cosa distinta por completo.", tipo="inconsistente")], "errores": []}
        a = codigos_a_huellas(MEC, ia, NORMAS)
        self.assertEqual(a, codigos_a_huellas(MEC, ia, NORMAS))
        self.assertEqual(set(a), {"A-01", "A-02"})

    def test_filtro_y_copiar_avance_en_pantalla(self):
        doc = self._doc([_h(1, "Falta A.", sev="alta")])
        self.assertIn('id="copiar"', doc)
        self.assertIn("/poesavance", doc)
        self.assertIn('data-f="alta"', doc)


if __name__ == "__main__":
    unittest.main()


class GuiaDeLevantamientoTest(unittest.TestCase):
    def _doc(self):
        hall = [
            {"origen": "requisito_validado", "procedimiento": "ALMACEN", "tipo": "inconsistente", "severidad": "media", "descripcion": "Fija revision cada 2 anos",
             "norma_ref": "RM-1053-2020", "numero": 5, "pagina_inicio": 30, "pagina": 32, "articulo": "Art. 4",
             "cita": "Los POE deben estar actualizados", "en_poes": "Dice <i>cada 2 anos</i>", "accion": "Cambiar el plazo de revision",
             "texto_sugerido": "Revisar al menos una vez al ano", "evidencia": ["Acta de aprobacion del DT", "Registro de capacitacion"]},
            {"origen": "requisito_validado", "procedimiento": "RECEPCION", "tipo": "falta", "severidad": "alta", "descripcion": "Sin registro de temperatura",
             "norma_ref": "RM-1053-2020", "numero": 2, "pagina_inicio": 10, "accion": "Agregar el registro",
             "evidencia": ["Registro de capacitacion"]},
        ]
        return _informe(reporte_ia={"hallazgos": hall, "descartados": 0, "errores": []})

    def test_muestra_pagina_que_dice_que_hacer_y_documentos(self):
        doc = self._doc()
        for texto in ("Pág. 32", "Qué dice su POES", "Qué exige la norma", "Qué hacer", "Documentos que lo sustentan",
                      "Redacción propuesta", "Revisar al menos una vez al ano", "Plazo sugerido"):
            self.assertIn(texto, doc)
        self.assertNotIn("<i>cada 2 anos</i>", doc)  # escapado

    def test_ruta_ordenada_por_pagina(self):
        doc = self._doc()
        ruta = doc[doc.index('id="ruta"'):doc.index('id="checklist"')]
        self.assertLess(ruta.index("pág. 10"), ruta.index("pág. 32"))

    def test_expediente_une_documentos_repetidos(self):
        doc = self._doc()
        expe = doc[doc.index('id="expediente"'):doc.index('id="anexo"')]
        self.assertEqual(expe.count("Registro de capacitacion"), 1)
        self.assertIn("Acta de aprobacion del DT", expe)

    def test_reporte_viejo_sin_guia_no_falla(self):
        doc = _informe()
        self.assertIn("Qué hacer", doc)
        self.assertNotIn("Documentos que lo sustentan", doc)
        self.assertNotIn('id="expediente"', doc)


class RedaccionYReferenciaTest(unittest.TestCase):
    def _doc(self, actual="El propietario aprueba los POE", generado=datetime(2026, 12, 16, 19, 0, tzinfo=timezone.utc), fecha="2026-06-01"):
        normas = {"RM-1053-2020": dict(NORMAS["RM-1053-2020"], fecha_publicacion=fecha)}
        hall = [{"origen": "requisito_validado", "procedimiento": "POE", "tipo": "inconsistente", "severidad": "alta", "descripcion": "Aprobacion",
                 "norma_ref": "RM-1053-2020", "numero": 1, "pagina_inicio": 7, "pagina": 8, "texto_actual": actual,
                 "texto_sugerido": "Los POE los aprueba el Director Tecnico", "accion": "Cambiar el responsable"}]
        return _informe(reporte_ia={"hallazgos": hall, "descartados": 0, "errores": []}, normas=normas, generado_en=generado)

    def test_muestra_texto_actual_con_pagina_y_propuesta(self):
        doc = self._doc()
        self.assertIn("Texto actual en su POES (pág. 8)", doc)
        self.assertIn("reemplaza el texto actual", doc)
        self.assertIn("Director Técnico contra la norma", doc)

    def test_sin_texto_actual_es_insertar(self):
        doc = self._doc(actual=None)
        self.assertIn("agregar en la pág. 8", doc)
        self.assertNotIn("Texto actual en su POES", doc)

    def test_marca_norma_reciente_solo_si_es_de_ultimo_ano(self):
        self.assertIn("norma reciente", self._doc(fecha="2026-06-01"))
        self.assertNotIn("norma reciente", self._doc(fecha="2020-12-01"))
        self.assertIn("publicada 01/06/2026", self._doc(fecha="2026-06-01"))

    def test_texto_actual_se_escapa(self):
        doc = self._doc(actual="<script>alert(1)</script> aprueba los POE")
        self.assertNotIn("<script>alert(1)", doc)
        self.assertIn("&lt;script&gt;alert(1)", doc)


class SinRevisionDeContenidoTest(unittest.TestCase):
    def _sin_ia(self, **extra):
        return _informe(reporte_mecanico={"incompletos": [], "normas": {"vigente": ["LEY 29459"], "no_esta_en_base": ["LEY 26842"]},
                                          "avisos": ["x"]},
                        reporte_ia={"hallazgos": [], "descartados": 0, "errores": []},
                        procedimientos_meta=[], procedimiento_titulos=[], **extra)

    def test_sin_procedimientos_revisados_no_dice_observado(self):
        doc = self._sin_ia()
        self.assertIn("REVISIÓN INCOMPLETA", doc)
        self.assertIn("Contenido no revisado con IA", doc)
        self.assertNotIn(">OBSERVADO<", doc)

    def test_con_procedimientos_revisados_y_sin_hallazgos_no_se_marca(self):
        doc = _informe(reporte_mecanico={"incompletos": [], "normas": {}, "avisos": []},
                       reporte_ia={"hallazgos": [], "descartados": 0, "errores": []},
                       procedimientos_meta=[{"numero": 1, "pagina_inicio": 1, "paginas_fisicas": 3}],
                       procedimiento_titulos=["RECEPCION"])
        self.assertNotIn("Contenido no revisado con IA", doc)

    def test_seccion_inferida_se_etiqueta_como_seccion(self):
        hall = [{"origen": "requisito_validado", "procedimiento": "PROCEDIMIENTO A", "tipo": "falta", "severidad": "alta", "descripcion": "x",
                 "norma_ref": "RM-1053-2020", "numero": 3, "pagina_inicio": 9, "inferido": True}]
        doc = _informe(reporte_ia={"hallazgos": hall, "descartados": 0, "errores": []})
        self.assertIn("Sección 003", doc)


class DocumentoImpresoTest(unittest.TestCase):
    def test_portada_con_hora_de_lima_y_nombre_legible(self):
        doc = _informe(file_name="manual_poes_7e8524fbf544896d6aa799de5f1f8578.pdf",
                       generado_en=datetime(2026, 12, 30, 5, 41, tzinfo=timezone.utc), informe_id="120959ca")
        portada = doc[doc.index('class="portada'):doc.index("Resumen ejecutivo</h2>")]
        self.assertIn("30/12/2026 00:41 (hora de Lima)", portada)
        self.assertIn('<p class="p-doc">manual poes</p>', portada)
        self.assertIn("Informe N° 120959ca", portada)
        self.assertNotIn(" UTC", doc)

    def test_nombre_legible_no_pierde_palabras_ni_numeros(self):
        self.assertEqual(nombre_legible("Manual POES 2025.pdf"), "Manual POES 2025")
        self.assertEqual(nombre_legible("7e8524fbf544896d6aa799de5f1f8578.pdf"), "7e8524fbf544896d6aa799de5f1f8578.pdf")
        self.assertEqual(nombre_legible(None), "POES")

    def test_indice_solo_enlaza_secciones_que_existen(self):
        for doc in (_informe(), _informe(reporte_mecanico={}, reporte_ia={"hallazgos": []})):
            indice = doc[doc.index('class="portada'):doc.index("p-nota")]
            for destino in re.findall(r'href="#([^"]+)"', indice):
                self.assertIn(f'id="{destino}"', doc)

    def test_redaccion_larga_completa_no_se_marca_como_cortada(self):
        larga = "Registrar la temperatura dos veces al dia " * 12
        doc = _informe(reporte_ia={"hallazgos": [
            {"origen": "requisito_validado", "procedimiento": "P", "tipo": "falta", "severidad": "alta", "descripcion": "x",
             "norma_ref": "RM-1053-2020", "numero": 1, "texto_sugerido": larga.strip()}], "errores": []})
        self.assertIn(f"«{larga.strip()}»", doc)

    def test_cuadro_lista_cada_observacion_una_vez(self):
        doc = _informe()
        cuadro = doc[doc.index('id="cuadro"'):doc.index('id="checklist"')]
        codigos = re.findall(r'<td class="cod"><a href="#obs-([^"]+)"', cuadro)
        self.assertEqual(sorted(codigos), sorted(re.findall(r'<article id="obs-([^"]+)"', doc)))
        self.assertLess(cuadro.index("Prioridad alta: 1"), cuadro.index("Citas normativas y estructura"))


class DosNivelesTest(unittest.TestCase):
    def test_sugerencia_sin_cita_va_a_su_seccion_y_no_a_las_tarjetas(self):
        doc = construir_informe_html(
            file_name="m.pdf", generado_en=datetime(2026, 12, 22, tzinfo=timezone.utc),
            reporte_mecanico={}, procedimientos_meta=[{"numero": 1}], procedimiento_titulos=["P"], normas=NORMAS,
            reporte_ia={"hallazgos": [
                {"procedimiento": "P", "numero": 1, "tipo": "falta", "severidad": "alta", "descripcion": "Con respaldo",
                 "norma_ref": "RM-1053-2020", "origen": "requisito_validado", "cita": "texto", "articulo": "Art. 1"},
                {"procedimiento": "P", "numero": 1, "tipo": "falta", "severidad": "alta", "descripcion": "Opinion de la IA",
                 "norma_ref": "RM-1053-2020"},
            ], "errores": []},
        )
        self.assertIn("Sugerencias de la IA", doc)
        self.assertIn('<details id="obs-A-02"', doc)
        self.assertIn('<article id="obs-A-01"', doc)

    def test_norma_modificada_no_genera_alerta_de_vigencia(self):
        from agents.poes_informe_html import calcular_confianza
        self.assertEqual(calcular_confianza("c", {"estado_vigencia": "modificada"}, True)[0], "alta")
        self.assertEqual(calcular_confianza("c", {"estado_vigencia": "derogada"}, True)[0], "baja")
        self.assertEqual(calcular_confianza("c", {"estado_vigencia": "derogada_parcialmente"}, True)[0], "alta")
        self.assertIn("tuvo cambios", calcular_confianza("c", {"estado_vigencia": "modificada"}, True)[1])
        self.assertEqual(calcular_confianza("c", {"estado_vigencia": "sin_verificar"}, True)[0], "baja")
        self.assertIn("proyecto", calcular_confianza("c", {"estado_vigencia": "proyecto"}, True)[1])


class VencidoUnificadoTest(unittest.TestCase):
    def test_vencido_repetido_con_normas_distintas_es_una_sola_fila(self):
        hall = [
            {"procedimiento": f"P{n}", "numero": n, "pagina_inicio": n, "tipo": "desactualizado", "severidad": "alta",
             "descripcion": "El POES tiene fecha de vigencia hasta el 15/02/2025, por lo que se encuentra vencido.",
             "norma_ref": ref}
            for n, ref in ((1, "RM-1053-2020"), (2, "LEY-29459"), (3, "DS-014-2011-SA"))
        ]
        doc = construir_informe_html(
            file_name="m.pdf", generado_en=datetime(2026, 12, 22, tzinfo=timezone.utc), reporte_mecanico={},
            procedimientos_meta=[{"numero": 1}], procedimiento_titulos=["P"], normas=NORMAS,
            reporte_ia={"hallazgos": hall, "errores": []},
        )
        self.assertEqual(doc.count('id="obs-A-'), 1)

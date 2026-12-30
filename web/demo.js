// Demostración: responde como la función real, con una botica, un manual y pagos
// inventados. Las alertas y normas son públicas, tomadas de DIGEMID en diciembre
// de 2026. Las citas son textuales de requisitos ya validados en RegAlert.
import { PLANES, RECARGA } from "./planes.js";

const DIGEMID = "https://www.digemid.minsa.gob.pe/";
const MANUAL = "manual-poes-v3.pdf";

const HOJAS = {
  3: ["2. Base legal", "Este manual se sustenta en las normas siguientes: Decreto Supremo N.º 014-2011-SA, Reglamento de Establecimientos Farmacéuticos. Ley N.º 29459.", "El director técnico revisa la base legal una vez al año y cada vez que se publique una modificación."],
  7: ["4. Recepción", "Al llegar el pedido, el personal encargado recibe las cajas. Se revisa que el pedido esté conforme. Luego se firma la guía de remisión.", "Los productos se trasladan al área de almacenamiento el mismo día. Las devoluciones se separan y se avisa al proveedor."],
  12: ["6. Control de temperatura", "El personal de turno verifica el termohigrómetro del área de dispensación. La temperatura se anota de lunes a viernes al iniciar la jornada. El formato F-03 se archiva al cierre de cada mes.", "Si la lectura sale del rango, se avisa al director técnico y se anota la medida tomada."],
  13: ["6. Control de temperatura", "Los productos refrigerados se guardan en la refrigeradora del almacén. El termómetro se cambia cuando deja de funcionar. Se evita abrir la puerta sin necesidad.", "Ante un corte de energía se usan cajas térmicas con acumuladores de frío."],
  18: ["9. Productos vencidos", "Cada mes se revisa la fecha de vencimiento de las existencias. Los productos vencidos se informan al encargado. El resultado se anota en el cuaderno de control.", "Los productos por vencer en los próximos tres meses se colocan al frente del anaquel."],
  21: ["11. Limpieza", "La limpieza se realiza antes de abrir al público. El personal de turno limpia pisos, anaqueles y mostrador. Los insumos se guardan en un armario separado.", "Los paños del área de dispensación no se usan en otras áreas."],
};

const BPOF = "RM 554-2022-MINSA";
const observacion = (severidad, pagina, descripcion, texto_actual, norma, articulo, cita, accion, texto_propuesto, evidencia, respaldada = true) => ({
  procedimiento: HOJAS[pagina][0], severidad, descripcion, norma, articulo, cita, pagina,
  norma_estado: { [BPOF]: "modificada", "DS 014-2011-SA": "derogada_parcialmente" }[norma] ?? null, norma_enlace: null, norma_ajena: null,
  texto_cortado: false, texto_aplicado: null, pagina_fin: pagina,
  en_manual: null, texto_actual, accion, texto_propuesto, evidencia: [evidencia], respaldada,
});

const OBSERVACIONES = [
  observacion("alta", 12, "El registro de temperatura no cubre todos los días", "La temperatura se anota de lunes a viernes al iniciar la jornada.", BPOF, "página 46", "Se cuenta con el registro de temperatura a intervalos predeterminados de acuerdo a los rangos establecidos", "Definir horarios fijos de control para todos los días de atención.", "La temperatura se registra dos veces al día, al abrir y al cerrar, todos los días de atención.", "Formato F-03 completo del último mes"),
  observacion("alta", 18, "No indica cómo separar los productos expirados", "Los productos vencidos se informan al encargado.", "DS 014-2011-SA", "artículo 46", "expirados deben ser identificados con la leyenda correspondiente y retirados de los anaqueles de venta", "Agregar los pasos de identificación, retiro y traslado al área de bajas.", "Todo producto expirado se rotula, se retira del anaquel el mismo día y se traslada al área de bajas.", "Registro de bajas y foto del área rotulada"),
  observacion("media", 3, "Cita un reglamento sin mencionar que fue modificado", "Decreto Supremo N.º 014-2011-SA, Reglamento de Establecimientos Farmacéuticos.", "DS 008-2025-SA", "título de la norma", "Decreto Supremo que modifica artículos del Reglamento de Establecimientos Farmacéuticos", "Revisar los artículos citados y actualizar la base legal.", "Decreto Supremo N.º 014-2011-SA y sus modificatorias, entre ellas el Decreto Supremo N.º 008-2025-SA.", "Página de base legal actualizada"),
  observacion("media", 7, "La recepción no detalla qué se verifica", "Se revisa que el pedido esté conforme.", BPOF, "numeral 7.5.1.5", "Se realiza la revisión de los productos y/o dispositivos, y documentos presentados por el proveedor", "Listar los datos mínimos que se comparan.", "Se compara cada producto con la guía: nombre, presentación, lote, vencimiento, registro sanitario y cantidad.", "Formato de recepción con lote y vencimiento"),
  observacion("media", 13, "Falta la calibración del equipo de cadena de frío", "El termómetro se cambia cuando deja de funcionar.", BPOF, "página 15", "deben ser calificados y/o calibrados", "Indicar la frecuencia de calibración y dónde se archiva el certificado.", "El termohigrómetro se calibra según el programa anual y su certificado se archiva en la carpeta técnica.", "Certificado de calibración vigente"),
  observacion("baja", 21, "La limpieza no deja registro", "El personal de turno limpia pisos, anaqueles y mostrador.", BPOF, "página 16", "Se deben mantener los registros de cada una de estas operaciones", "Crear un formato con fecha, área, responsable y firma.", "Cada limpieza se anota en el formato correspondiente con fecha, área, responsable y firma.", "Formato de limpieza del último mes"),
  observacion("baja", 7, "Conviene nombrar al suplente que recibe pedidos", "el personal encargado recibe las cajas", null, null, null, "Indicar quién recibe cuando falta el encargado.", "Recibe el técnico de turno; en su ausencia, el director técnico.", "Lista de responsables por turno", false),
];

OBSERVACIONES.forEach((o, i) => Object.assign(o, { i, estado: { 2: "por_confirmar", 5: "levantada" }[i] ?? "pendiente" }));

const hace = (dias) => new Date(Date.now() - dias * 864e5).toISOString();
const documento = (id, nombre, estado, estado_texto, paginas, dias, otros = {}) => ({
  id, nombre, estado, estado_texto, paginas, subido: hace(dias), revisado: null, precio: null, analisis: null,
  observaciones: [], avance: null, sin_revisar: 0, revisable: null, pago_en_verificacion: false, pago_rechazado: false, yape: null, sustentos: [], igual_a: null, anterior: null, resueltas: null, informe: false, ...otros,
});
const analisis = (procedimientos, otros = {}) => ({ lectura_pct: 100, procedimientos, incompletos: [], indice: [], vigencia_vencida: [], avisos: [], ...otros });

const DOCUMENTOS = [
  documento("poes-almacen", "poes-almacenamiento.pdf", "cotizado", "Falta decidir la revisión", 16, 1, { precio: 12, revisable: true, yape: { numero: "9XX XXX XXX", titular: "Cuenta de ejemplo" }, analisis: analisis(4) }),
  documento("manual", MANUAL, "revisado", "Revisado", 34, 6, {
    revisado: hace(5), observaciones: OBSERVACIONES, avance: { total: 6, levantadas: 1 },
    sustentos: [{ id: "base-legal", observacion: 2, nombre: "base-legal-actualizada.pdf", foto: false, subido: hace(1) }],
    analisis: analisis(9, { indice: ["El índice ubica Limpieza en la página 20 y empieza en la 21"] }),
  }),
  documento("poes-dispensacion", "poes-dispensacion.pdf", "confirmado_ia", "En revisión", 12, 0, { analisis: analisis(3) }),
];

const alerta = (clave, fecha, tipo, tipo_texto, titulo, texto) => {
  const [numero, anio] = clave.split("-");
  return { clave, fecha, tipo, tipo_texto, titulo, texto, pdf: `${DIGEMID}Archivos/Alertas/${anio}/ALERTA_${numero}-${anio.slice(2)}.pdf`, ficha: null };
};
const FALSIFICADOS = "Productos farmacéuticos falsificados incautados en acciones de control y vigilancia sanitaria";
const RETIRO = "Retiro del mercado de un lote de producto farmacéutico observado por resultado crítico de control de calidad";
const EXTRACTO = "\n2. Este es un extracto para la demostración. El texto completo y la lista de lotes están en el PDF oficial.";
const ALERTAS = [
  alerta("151-2026", "2026-12-14", "retiro", "Retiro del mercado", RETIRO, "1. Ropenem 500 mg (meropenem), polvo para solución inyectable. No conforme en el ensayo de partículas visibles." + EXTRACTO),
  alerta("150-2026", "2026-12-14", "falsificado", "Producto falsificado", FALSIFICADOS, "1. Frutenzima Forte, Ergotrate y otros productos." + EXTRACTO),
  alerta("149-2026", "2026-12-14", "sin_registro", "Sin registro sanitario", "Aclaración de la comercialización ilegal por redes sociales de producto farmacéutico sin registro sanitario", "1. El producto se comercializa sin registro sanitario." + EXTRACTO),
  alerta("146-2026", "2026-12-04", "falsificado", "Producto falsificado", FALSIFICADOS, "1. Panadol Antigripal NF, Miofedrol Relax Plus NF y otros productos." + EXTRACTO),
  alerta("143-2026", "2026-12-04", "retiro", "Retiro del mercado", RETIRO, "1. Gluconato de calcio 10 %, solución inyectable. No conforme en el ensayo de partículas visibles." + EXTRACTO),
  alerta("142-2026", "2026-11-19", "retiro", "Retiro del mercado", "Retiro del mercado de un lote de dispositivo médico observado por resultado crítico de control de calidad", "1. Guantes quirúrgicos estériles de un solo uso. No conforme en ausencia de agujeros." + EXTRACTO),
];

const norma = (titulo, fecha, estado, por, enlace) => ({ clave: titulo, titulo, anio: Number(fecha.slice(0, 4)), fecha, estado, estado_texto: estado, por, nota: null, prueba: null, prueba_enlace: null, enlace });
const NORMAS = [
  norma("DS 008-2025-SA, modifica el Reglamento de Establecimientos Farmacéuticos", "2025-06-10", "sin_verificar", null, `${DIGEMID}webDigemid/normas-legales/2025/decreto-supremo-n-008-2025-sa/`),
  norma("RM 810-2024-MINSA, modifica el Manual de Buenas Prácticas de Oficina Farmacéutica", "2024-11-23", "sin_verificar", null, `${DIGEMID}webDigemid/normas-legales/2024/resolucion-ministerial-n-810-2024-minsa/`),
  norma("RM 554-2022-MINSA, Manual de Buenas Prácticas de Oficina Farmacéutica", "2022-07-27", "modificada", "RM 810-2024-MINSA y otras 3", "https://www.gob.pe/institucion/minsa/normas-legales/3302257-554-2022-minsa"),
  norma("DS 014-2011-SA, Reglamento de Establecimientos Farmacéuticos", "2011-07-27", "derogada_parcialmente", "DS 008-2025-SA y otras 12", `${DIGEMID}webDigemid/normas-legales/2011/decreto-supremo-no-014-2011-sa/`),
  norma("Ley 29459, Ley de los productos farmacéuticos, dispositivos médicos y productos sanitarios", "2009-11-26", "modificada", "Ley 32319 y otras 2", "https://www.gob.pe/institucion/congreso-de-la-republica/normas-legales/2813441-29459"),
  norma("RM 1753-2002-SA/DM", "2002-11-10", "derogada", "RM 116-2018", `${DIGEMID}webDigemid/normas-legales/2002/resolucion-ministerial-no-1753-2002-sa-dm/`),
];

const PERFIL = { botica: "Botica de ejemplo", ruc: null, direccion: null, distrito: "Lima", director_tecnico: null, colegiatura: null, microempresa: null };
const plano = (texto) => texto.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase();
const lista = (nombre, filas) => ({ [nombre]: filas, total: filas.length, pagina: 1, por_pagina: 20 });

const PAGOS = [
  { concepto: "Plan Básico", monto: 29, operacion: "000555101", estado: "confirmado", fecha: hace(12) },
  { concepto: "Revisión de POES", monto: 18.5, operacion: "000555087", estado: "confirmado", fecha: hace(6) },
];

/** Devuelve lo mismo que daría la función real, o null si no existe. */
export function responderDemo(ruta, cuerpo) {
  const url = new URL(ruta, "https://demo.invalid");
  const [recurso, id, sub, extra] = url.pathname.split("/").filter(Boolean).map(decodeURIComponent);
  const q = plano(url.searchParams.get("q") ?? "");
  if (recurso === "cuenta") {
    if (id === "perfil") return Object.assign(PERFIL, cuerpo);
    if (id === "pago") {
      const plan = PLANES.find((p) => p.clave === cuerpo.concepto);
      PAGOS.unshift({ concepto: plan ? `Plan ${plan.nombre}` : `Recarga de ${RECARGA.consultas} consultas`, monto: plan?.precio ?? RECARGA.precio, operacion: cuerpo.operacion, estado: "pendiente", fecha: hace(0) });
      return cuerpo;
    }
    if (id) return null;
    return {
      nombre: "Botica de ejemplo", telefono: "•••000", administrador: false, perfil: PERFIL, google: false,
      plan: "Básico", plan_vence: hace(-18), prueba: null,
      plan_clave: "basico", plan_vencido: null, vencio: null, yape: { numero: "900 000 000", titular: "Ejemplo" }, pagos: PAGOS,
    };
  }
  if (recurso === "documentos") {
    if (!id) return { documentos: DOCUMENTOS };
    if (sub === "pago") {
      Object.assign(DOCUMENTOS.find((d) => d.id === id), { pago_en_verificacion: true, yape: null });
      return cuerpo;
    }
    if (sub === "avance") {
      const cambios = (cuerpo.observaciones ?? [cuerpo.observacion]).map((i) => {
        const o = OBSERVACIONES[i];
        o.estado = cuerpo.estado;
        if (cuerpo.sin_texto || ["pendiente", "no_aplica"].includes(o.estado)) o.texto_aplicado = null;
        else o.texto_aplicado = cuerpo.texto ?? (cuerpo.propuestos ? o.texto_propuesto : o.texto_aplicado);
        return { observacion: i, estado: o.estado, texto: o.texto_aplicado };
      });
      const cuentan = OBSERVACIONES.filter((o) => o.respaldada && o.estado !== "no_aplica");
      DOCUMENTOS.find((d) => d.id === id).avance = { total: cuentan.length, levantadas: cuentan.filter((o) => o.estado === "levantada").length };
      return { cambios };
    }
    if (sub === "texto") {
      return { paginas: Array.from({ length: 34 }, (_, n) => HOJAS[n + 1]?.join("\n\n") ?? "Página sin observaciones en esta demostración.") };
    }
    if (sub === "paginas") return HOJAS[extra] ? { numero: Number(extra), texto: HOJAS[extra].join("\n\n") } : null;
    return sub ? null : DOCUMENTOS.find((d) => d.id === id) ?? null;
  }
  if (recurso === "alertas") {
    if (id) return ALERTAS.find((a) => a.clave === id) ?? null;
    return lista("alertas", ALERTAS.filter((a) => plano(`${a.clave} ${a.titulo} ${a.texto}`).includes(q)));
  }
  if (recurso === "normas") {
    if (id === "resumen") {
      const estados = {};
      for (const n of NORMAS) estados[n.estado] = (estados[n.estado] ?? 0) + 1;
      return { total: NORMAS.length, estados };
    }
    const estado = url.searchParams.get("estado");
    return lista("normas", NORMAS.filter((n) => plano(n.titulo).includes(q) && (!estado || n.estado === estado)));
  }
  return null;
}

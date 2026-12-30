// Reglas puras del cobro de planes (sin red ni base de datos), para poder
// probarlas con `deno test`. index.ts hace las consultas y los mensajes.

export type SuscripcionActual = {
  nivel: string;
  estado: string;
  fecha_fin: string | null;
} | null;

/** Precio mensual en soles de cada plan. */
export const NIVEL_PRECIOS: Record<string, number> = {
  gratis: 0,
  basico: 29,
  consultoria: 79,
  empresarial: 199,
};

/** Dias que da cada pago mensual. */
export const DIAS_PLAN = 30;

/** Consultas con IA por dia de cada plan. null = sin limite por usuario. */
export const NIVEL_LIMITES_DIARIOS: Record<string, number | null> = {
  gratis: 5,
  basico: 5,
  consultoria: 20,
  empresarial: null,
};

/** Cupo diario de un plan. Un nivel desconocido usa el cupo gratis; null se
 * devuelve tal cual (con `??` el plan empresarial caia al cupo gratis). */
export function limiteDiarioPlan(nivel: string): number | null {
  return Object.hasOwn(NIVEL_LIMITES_DIARIOS, nivel)
    ? NIVEL_LIMITES_DIARIOS[nivel]
    : NIVEL_LIMITES_DIARIOS.gratis;
}

function sumarDias(isoDate: string, dias: number): string {
  const [year, month, day] = isoDate.split("-").map(Number);
  return new Date(Date.UTC(year, month - 1, day + dias)).toISOString().slice(0, 10);
}

/** true si la suscripcion esta activa y no ha vencido (el dia de fecha_fin cuenta). */
export function suscripcionVigente(actual: SuscripcionActual, hoy: string): boolean {
  return actual?.estado === "activo" && (!actual.fecha_fin || actual.fecha_fin >= hoy);
}

/** Fecha de fin al confirmar un pago. Renovar el MISMO plan antes de que venza
 * suma los dias a los que quedaban; un plan distinto, vencido o cancelado
 * empieza a contar desde hoy. */
export function calcularFechaFinPago(
  actual: SuscripcionActual,
  nivelPagado: string,
  hoy: string,
  dias: number,
): string {
  const renueva = suscripcionVigente(actual, hoy) && actual?.nivel === nivelPagado && actual.fecha_fin;
  return sumarDias(renueva ? actual!.fecha_fin! : hoy, dias);
}

/** Deja el codigo de operacion de Yape en solo digitos, para que "012-345 678"
 * y "012345678" cuenten como el mismo pago. Devuelve null si no parece un
 * codigo (por ejemplo, si copian literalmente "codigo_de_operacion"). */
export function normalizarCodigoOperacion(texto: string): string | null {
  const codigo = texto.replace(/[\s\-.#<>]/g, "");
  return /^\d{6,20}$/.test(codigo) ? codigo : null;
}

// digemid_pagos_yape.nivel guarda que se pago: el nombre de un plan, o
// "poes:<id>" para la revision de un documento.
const PREFIJO_POES = "poes:";

export function conceptoPoes(poesId: string): string {
  return `${PREFIJO_POES}${poesId}`;
}

export function poesIdDeConcepto(concepto: string): string | null {
  return concepto.startsWith(PREFIJO_POES) ? concepto.slice(PREFIJO_POES.length) : null;
}

// Empresarial no tiene cupo diario: usa una ventana de horas que empieza con la
// primera consulta, mas un tope por semana que acota el costo de la IA.
export const VENTANA_HORAS = 5;
export const VENTANA_CONSULTAS = 30;
export const SEMANA_CONSULTAS = 300;
const HORA_MS = 60 * 60 * 1000;
export const SEMANA_MS = 7 * 24 * HORA_MS;

export type EstadoVentana = {
  restantes: number;
  tope: number;
  motivo: "ventana" | "semana";
  /** Cuando se libera cupo; null si aun no hay una ventana abierta. */
  liberaEn: Date | null;
};

/** Cupo de Empresarial segun las consultas de los ultimos 7 dias. Informa el
 * limite que este mas cerca de agotarse. */
export function estadoVentana(consultas: Date[], ahora: Date): EstadoVentana {
  const ahoraMs = ahora.getTime();
  const tiempos = consultas
    .map((fecha) => fecha.getTime())
    .filter((t) => t > ahoraMs - SEMANA_MS)
    .sort((a, b) => a - b);

  let inicio: number | null = null;
  let usadas = 0;
  for (const t of tiempos) {
    if (inicio === null || t >= inicio + VENTANA_HORAS * HORA_MS) {
      inicio = t;
      usadas = 0;
    }
    usadas += 1;
  }
  if (inicio !== null && ahoraMs >= inicio + VENTANA_HORAS * HORA_MS) {
    inicio = null;
    usadas = 0;
  }

  const restantesVentana = Math.max(0, VENTANA_CONSULTAS - usadas);
  const restantesSemana = Math.max(0, SEMANA_CONSULTAS - tiempos.length);

  if (restantesSemana < restantesVentana || restantesSemana === 0) {
    // Se libera cupo cuando la consulta que completa el tope cumple 7 dias.
    const clave = tiempos[Math.max(0, tiempos.length - SEMANA_CONSULTAS)];
    return {
      restantes: restantesSemana,
      tope: SEMANA_CONSULTAS,
      motivo: "semana",
      liberaEn: new Date(clave + SEMANA_MS),
    };
  }

  return {
    restantes: restantesVentana,
    tope: VENTANA_CONSULTAS,
    motivo: "ventana",
    liberaEn: inicio === null ? null : new Date(inicio + VENTANA_HORAS * HORA_MS),
  };
}

/** Cupo de un plan, para los textos que ve el cliente. */
export function describirCupo(nivel: string): string {
  const limite = limiteDiarioPlan(nivel);
  return limite === null
    ? `sin límite diario (hasta ${VENTANA_CONSULTAS} consultas cada ${VENTANA_HORAS} horas y ${SEMANA_CONSULTAS} por semana)`
    : `${limite} consultas/día`;
}

export const RECARGA_CONSULTAS = 50;
export const RECARGA_PRECIO = 10;

// El concepto guarda cuantas consultas se compraron, para que cambiar el tamano
// de la recarga no altere las que ya se pagaron.
const PREFIJO_RECARGA = "recarga:";

export function conceptoRecarga(consultas: number): string {
  return `${PREFIJO_RECARGA}${consultas}`;
}

export function consultasDeRecarga(concepto: string): number | null {
  if (!concepto.startsWith(PREFIJO_RECARGA)) return null;
  const consultas = Number(concepto.slice(PREFIJO_RECARGA.length));
  return Number.isInteger(consultas) && consultas > 0 ? consultas : null;
}

/** Consultas de recarga que quedan: las compradas y confirmadas menos las gastadas. */
export function saldoRecarga(conceptosConfirmados: string[], gastadas: number): number {
  const compradas = conceptosConfirmados.reduce((total, c) => total + (consultasDeRecarga(c) ?? 0), 0);
  return Math.max(0, compradas - gastadas);
}

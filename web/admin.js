// Panel de administrador: pagos por verificar, usuarios y sus planes.
import { esc, icono, marca } from "./piezas.js";
import { abrirPanel, panelAbierto, pedirPanel } from "./llave.js";
import { PLANES } from "./planes.js";

const SITUACION = {
  activo: ["Activo", "verde"],
  por_vencer: ["Por vencer", "ambar"],
  vencido: ["Vencido", "rojo"],
  prueba: ["En prueba", "azul"],
  cortesia: ["Gratis sin vencimiento", ""],
  sin_plan: ["Sin plan", ""],
};
const ESTADO_PAGO = { pendiente: ["Por verificar", "ambar"], confirmado: ["Confirmado", "verde"], rechazado: ["Rechazado", "rojo"] };
const persona = (u) => u.nombre || (u.usuario && !/^\d+$/.test(u.usuario) ? `@${u.usuario}` : "Sin nombre");

/** Página del panel, según la parte de la ruta. `u` trae los formatos de la aplicación. */
export async function panel(parte, filtros, u) {
  if (!panelAbierto()) return puerta(u);
  const [zona, id] = parte.split("/");
  if (zona === "usuarios" && id) return await ficha(id, u);
  if (zona === "usuarios") return await usuarios(filtros, u);
  if (zona === "pagos") return await pagos(filtros, u);
  return await resumen(u);
}

const pestanas = (actual) =>
  `<div class="pestanas" role="navigation" aria-label="Panel">${
    [["", "Resumen"], ["/pagos", "Pagos"], ["/usuarios", "Usuarios"]].map(([r, t]) =>
      `<a href="#admin${r}" ${r === actual ? 'aria-current="page"' : ""}>${t}</a>`
    ).join("")
  }</div>`;

const puerta = (u) =>
  u.cabecera("Administrar RegAlert", "Aquí confirmas pagos y activas planes, por eso pedimos una segunda prueba.") +
  `<section class="tarjeta puerta">${icono("candado")}<h2>Confirma que eres tú</h2><p>Usa la huella, el rostro o el PIN con que desbloqueas este equipo. No guardamos tu huella: se queda en tu equipo.</p>
  <p id="puerta" class="nota ambar" role="alert" hidden></p><button class="principal" data-hacer="abrir-panel">Continuar</button><small>La primera vez registras este equipo. El panel se cierra solo a los 30 minutos y al recargar la página.</small></section>`;

const filaPago = (p, u) => {
  const quien = p.nombre || "Sin nombre";
  return `<div class="cobro"><div><b>${esc(p.concepto)}</b><strong>${u.soles(p.monto)}</strong></div>
    <dl><div><dt>Cliente</dt><dd><a href="#admin/usuarios/${esc(p.usuario)}">${esc(quien)}</a></dd></div>${p.telefono ? `<div><dt>Teléfono</dt><dd>${esc(p.telefono)}</dd></div>` : ""}<div><dt>Operación</dt><dd>${esc(p.operacion)}</dd></div><div><dt>Reportado</dt><dd>${u.momento(p.fecha)}</dd></div></dl>${
    p.estado === "pendiente"
      ? `<div class="acciones"><button class="principal" data-hacer="resolver-pago" data-id="${esc(p.id)}" data-aprobar="1" data-que="${esc(`${p.concepto} de ${quien}, ${u.soles(p.monto)}, operación ${p.operacion}`)}">Confirmar pago</button><button data-hacer="resolver-pago" data-id="${esc(p.id)}" data-que="${esc(`${p.concepto} de ${quien}`)}">Rechazar</button></div>`
      : marca(...ESTADO_PAGO[p.estado])
  }</div>`;
};

async function resumen(u) {
  const r = await pedirPanel("/resumen");
  const s = r.situaciones;
  const cifras = [
    ["#admin/pagos?estado=pendiente", r.por_verificar, "Pagos por verificar"],
    ["#admin/usuarios", s.activo + s.por_vencer, "Con plan activo"],
    ["#admin/usuarios?estado=por_vencer", s.por_vencer, "Vencen en 5 días o menos"],
    ["#admin/pagos?estado=confirmado", `S/ ${Math.round(r.cobrado)}`, "Confirmado este mes"],
  ];
  return u.cabecera("Administrar RegAlert") + pestanas("") +
    `<div class="cifras">${cifras.map(([ruta, n, t]) => `<a href="${ruta}"><b>${n}</b><small>${t}</small></a>`).join("")}</div>
    <div class="dos"><section class="tarjeta"><header><h2>Pagos por verificar</h2>${r.por_verificar > r.pendientes.length ? `<a href="#admin/pagos?estado=pendiente">Ver los ${r.por_verificar}</a>` : ""}</header>${
      r.pendientes.map((p) => filaPago(p, u)).join("") || u.vacio("Nada por verificar", "Cuando alguien reporte un Yape, aparecerá aquí y te llegará por Telegram.")
    }</section>
    <div class="pila"><section class="tarjeta"><header><h2>Usuarios</h2><a href="#admin/usuarios">Ver todos</a></header><div class="barras">${
      Object.entries(SITUACION).map(([k, [t, tono]]) => `<a href="#admin/usuarios?estado=${k}"><span>${t}</span><b>${s[k]}</b><progress max="${Math.max(1, ...Object.values(s))}" value="${s[k]}" class="${tono}" aria-hidden="true"></progress></a>`).join("")
    }</div></section>
    <section class="tarjeta"><header><h2>Equipos con acceso</h2></header>${
      r.llaves.map((l) => `<div class="fila"><span class="cuadro azul">${icono("candado")}</span><span><b>${esc(l.nombre)}</b><small>${l.usada ? `Último ingreso: ${u.momento(l.usada)}` : `Registrado: ${u.momento(l.creada)}`}</small></span>${r.llaves.length > 1 ? `<button data-hacer="quitar-llave" data-id="${esc(l.id)}">Quitar</button>` : ""}</div>`).join("")
    }<div class="relleno">${r.llaves.length < 2 ? "<p>Registra también tu otro equipo: si pierdes este, no te quedas fuera.</p>" : ""}<button data-hacer="abrir-panel" data-registrar="1">Agregar otro equipo</button></div></section>
    <section class="tarjeta"><header><h2>Últimos cambios</h2></header><div class="relleno"><ul class="simple">${
      r.registro.map((x) => `<li>${esc(x.texto)} <small>${u.momento(x.fecha)}</small></li>`).join("")
    }</ul></div></section></div></div>`;
}

const filtro = (opciones, elegido, todos) =>
  `<select id="estado" aria-label="Filtrar"><option value="">${todos}</option>${
    Object.entries(opciones).map(([k, [t]]) => `<option value="${k}" ${elegido === k ? "selected" : ""}>${t}</option>`).join("")
  }</select>`;

async function pagos(filtros, u) {
  const r = await pedirPanel(`/pagos?${new URLSearchParams(filtros)}`);
  return u.cabecera("Pagos", u.plural(r.total, "pago", "pagos")) + pestanas("/pagos") +
    `<div class="herramientas">${filtro(ESTADO_PAGO, filtros.estado, "Todos los pagos")}</div><section class="tarjeta">${
      r.pagos.map((p) => filaPago(p, u)).join("") || u.vacio("Sin pagos", "No hay pagos con este filtro.")
    }</section>${u.paginador("admin/pagos", filtros, r)}`;
}

async function usuarios(filtros, u) {
  const r = await pedirPanel(`/usuarios?${new URLSearchParams(filtros)}`);
  return u.cabecera("Usuarios", u.plural(r.total, "usuario", "usuarios")) + pestanas("/usuarios") +
    `<div class="herramientas">${u.buscador("Busca por nombre, botica, RUC o teléfono", filtros.q)}${filtro(SITUACION, filtros.estado, "Todos los usuarios")}</div><section class="tarjeta">${
      r.usuarios.map((x) =>
        `<a class="fila" href="#admin/usuarios/${esc(x.id)}"><span class="cuadro azul">${icono("cuenta")}</span><span><b>${esc(persona(x))}</b><small>${
          [x.botica, x.telefono, x.plan && ["activo", "por_vencer", "vencido"].includes(x.situacion) && `Plan ${x.plan}, ${x.situacion === "vencido" ? "venció" : "vence"} el ${u.fecha(x.vence)}`].filter(Boolean).map(esc).join(". ") || "Sin más datos"
        }</small></span>${marca(...SITUACION[x.situacion])}</a>`
      ).join("") || u.vacio("Sin resultados", "Prueba con otra palabra o quita el filtro.")
    }</section>${u.paginador("admin/usuarios", filtros, r)}`;
}

async function ficha(id, u) {
  const x = await pedirPanel(`/usuarios/${encodeURIComponent(id)}`);
  const vigente = ["activo", "por_vencer"].includes(x.situacion);
  return `<a class="volver" href="#admin/usuarios">Volver a usuarios</a>` + u.cabecera(persona(x), "", marca(...SITUACION[x.situacion])) +
    `<div class="dos"><section class="tarjeta"><header><h2>Pagos</h2></header>${
      x.pagos.map((p) => `<div class="fila"><span><b>${esc(p.concepto)}</b><small>${u.fecha(p.fecha)}, operación ${esc(p.operacion)}</small></span>${marca(...ESTADO_PAGO[p.estado])}<strong>${u.soles(p.monto)}</strong></div>`).join("") || u.vacio("Sin pagos", "Esta persona aún no reporta ninguno.")
    }</section>
    <div class="pila"><section class="tarjeta"><header><h2>Datos</h2></header><div class="relleno">${
      u.ficha([["Botica", esc(x.botica)], ["RUC", esc(x.ruc)], ["Teléfono", esc(x.telefono)], ["Telegram", x.usuario && !/^\d+$/.test(x.usuario) ? `@${esc(x.usuario)}` : ""], ["Se registró", x.registrado && u.fecha(x.registrado)], ["Último uso", x.visto && u.fecha(x.visto)]])
    }</div></section>
    <section class="tarjeta"><header><h2>Plan</h2></header><div class="relleno"><p>${
      vigente ? `<b>${esc(x.plan)}</b>, ${x.vence ? `vence el ${u.fecha(x.vence)}` : "sin fecha de vencimiento"}.` : "No tiene un plan pagado activo."
    }</p><form id="dar-plan" class="en-linea" data-id="${esc(x.id)}"><label>Plan<select name="nivel">${
      PLANES.map((p) => `<option value="${p.clave}" ${p.nombre === x.plan ? "selected" : ""}>${p.nombre}</option>`).join("")
    }</select></label><label>Días desde hoy<input name="dias" type="number" min="1" max="366" value="30" required></label><button class="principal">Activar plan</button></form>
    <small>Úsalo para casos especiales. Si la persona pagó por Yape, confirma su pago: así se suman los días que le quedan.</small>${
      vigente ? `<button data-hacer="quitar-plan" data-id="${esc(x.id)}">Quitar el plan ahora</button>` : ""
    }</div></section></div></div>`;
}

const $puerta = () => document.getElementById("puerta");

export const accionesPanel = (pintar, avisar) => ({
  "abrir-panel": async (b) => {
    b.disabled = true;
    try {
      await abrirPanel(b.dataset.registrar === "1");
      await pintar();
      if (b.dataset.registrar) avisar("Equipo registrado");
    } catch (error) {
      if (error.estado === 401 || !$puerta()) throw error;
      $puerta().hidden = false;
      $puerta().textContent = error.message;
    } finally {
      b.disabled = false;
    }
  },
  "resolver-pago": async (b) => {
    const aprobar = b.dataset.aprobar === "1";
    const pregunta = aprobar ? `¿Ya viste este dinero en tu Yape?\n\n${b.dataset.que}` : `¿Rechazar este pago?\n\n${b.dataset.que}\n\nLe avisaremos por Telegram.`;
    if (!confirm(pregunta)) return;
    b.disabled = true;
    try {
      const { mensaje } = await pedirPanel(`/pagos/${b.dataset.id}`, { aprobar });
      avisar(mensaje);
    } finally {
      await pintar();
    }
  },
  "quitar-plan": async (b) => {
    if (!confirm("¿Quitar el plan ahora? La persona pierde sus beneficios de inmediato.")) return;
    await pedirPanel(`/usuarios/${b.dataset.id}/plan`, { quitar: true });
    await pintar();
    avisar("Plan quitado");
  },
  "quitar-llave": async (b) => {
    if (!confirm("¿Quitar este equipo? Ya no podrá abrir el panel.")) return;
    await pedirPanel(`/llaves/${encodeURIComponent(b.dataset.id)}`, undefined, "DELETE");
    await pintar();
    avisar("Equipo quitado");
  },
});

export async function darPlan(formulario, pintar, avisar) {
  const { nivel, dias } = Object.fromEntries(new FormData(formulario));
  if (!confirm(`¿Activar este plan por ${dias} días desde hoy? Reemplaza el plan que tenga.`)) return;
  const { mensaje } = await pedirPanel(`/usuarios/${formulario.dataset.id}/plan`, { nivel, dias: Number(dias) });
  await pintar();
  avisar(mensaje);
}

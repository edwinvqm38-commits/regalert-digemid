// Piezas de texto y HTML que comparten la portada y la aplicación.
import { CONFIG } from "./config.js";
import { LOGO as ESCUDO } from "./dibujos.js";

export const esc = (valor) => String(valor ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
const BOT = `https://t.me/${CONFIG.bot}`;

const TRAZOS = {
  inicio: "M4 11l8-7 8 7v9h-5v-6H9v6H4z",
  documentos: "M6 3h8l4 4v14H6zM14 3v4h4M9 12h6M9 16h6",
  alertas: "M6 17V11a6 6 0 0112 0v6l1 1H5zM10 21h4",
  normas: "M5 4h6l1 1 1-1h6v15h-6l-1 1-1-1H5zM12 5v15",
  cuenta: "M12 12a4 4 0 100-8 4 4 0 000 8zM4 21c0-5 4-6 8-6s8 1 8 6",
  telegram: "M21 4L3 11l6 2 2 6 3-4 5 4zM9 13l12-9",
  sigue: "M9 6l6 6-6 6",
  bajar: "M12 4v11M7 11l5 5 5-5M5 20h14",
  base: "M4 20h16M6 20V9M12 20V9M18 20V9M3 9l9-5 9 5z",
  botica: "M4 10h16v10H4zM3 10l2-6h14l2 6M12 13v5M9.500 15.500h5",
  ok: "M5 12l5 5 9-10",
  candado: "M6 11h12v9H6zM9 11V8a3 3 0 016 0v3",
  clip: "M19 11l-7 7a4.5 4.5 0 01-6.4-6.4l7.5-7.5a3 3 0 014.3 4.3l-7.5 7.4a1.5 1.5 0 01-2.1-2.1l6.7-6.7",
  salir: "M10 4H5v16h5M14 8l4 4-4 4M18 12H9",
};
export const icono = (nombre) => `<svg class="icono" viewBox="0 0 24 24" aria-hidden="true"><path d="${TRAZOS[nombre]}"/></svg>`;
export const LOGO = `<a class="logo" href="#inicio">${ESCUDO}<span>RegAlert</span></a>`;
export const marca = (texto, tono = "") => `<span class="marca ${tono}">${esc(texto)}</span>`;
/** inicio: parámetro con el que se abre el bot; "web" pide el código de entrada. */
export const enBot = (texto, clase = "", inicio = "") =>
  CONFIG.bot ? `<a class="boton ${clase}" href="${esc(BOT + (inicio && `?start=${inicio}`))}" target="_blank" rel="noopener">${icono("telegram")}${esc(texto)}</a>` : "";
export const externo = (url, texto, clase = "") =>
  url ? `<a class="boton ${clase}" href="${esc(url)}" target="_blank" rel="noopener">${esc(texto)}</a>` : "";

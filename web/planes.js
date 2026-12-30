// Planes que muestra la web. Los precios y límites los aplica el bot; una prueba
// (web_api.test.ts) avisa si aquí se promete algo distinto.
export const PLANES = [
  {
    clave: "basico", nombre: "Básico", precio: 29, porDia: 5,
    para: "Para una botica",
    incluye: ["5 consultas con IA al día", "Respuestas con la norma y el artículo", "Alertas y normas nuevas en tu chat"],
  },
  {
    clave: "consultoria", nombre: "Consultoría", precio: 79, porDia: 20,
    para: "Para quien asesora a varias boticas",
    incluye: ["20 consultas con IA al día", "Respuestas con la norma y el artículo", "Alertas y normas nuevas en tu chat"],
  },
  {
    clave: "empresarial", nombre: "Empresarial", precio: 199, porDia: null,
    para: "Para cadenas y droguerías",
    incluye: ["Hasta 30 consultas con IA cada 5 horas y 300 por semana", "Respuestas con la norma y el artículo", "Alertas y normas nuevas en tu chat"],
  },
];

/** Consultas extra para cualquier plan activo. */
export const RECARGA = { consultas: 50, precio: 10 };

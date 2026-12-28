// Planes que muestra la web. Los precios y límites los aplica el bot; una prueba
// (web_api.test.ts) avisa si aquí se promete algo distinto.
export const PLANES = [
  {
    clave: "basico", nombre: "Básico", precio: 29, sinLimite: false,
    para: "Para una botica",
    incluye: ["Consultas con IA todos los días", "Respuestas con la norma y el artículo", "Alertas y normas nuevas en tu chat"],
  },
  {
    clave: "consultoria", nombre: "Consultoría", precio: 79, sinLimite: false,
    para: "Para quien asesora a varias boticas",
    incluye: ["Más consultas con IA al día que el Básico", "Respuestas con la norma y el artículo", "Alertas y normas nuevas en tu chat"],
  },
  {
    clave: "empresarial", nombre: "Empresarial", precio: 199, sinLimite: true,
    para: "Para cadenas y droguerías",
    incluye: ["Consultas con IA sin límite diario", "Respuestas con la norma y el artículo", "Alertas y normas nuevas en tu chat"],
  },
];

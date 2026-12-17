-- Matriz de requisitos normativos para POES (modelo de comparacion explicito).
-- La llena scripts/poes_requisitos_generar.py con requisitos cuya cita literal
-- se verifico contra el texto de la norma; nacen como 'borrador' y solo una
-- persona los pasa a 'validado'. RLS sin politicas: solo service role.
create table if not exists digemid_poes_requisitos (
  id uuid primary key default gen_random_uuid(),
  huella text not null unique,                      -- idempotencia al regenerar
  tipo_establecimiento text not null default 'botica_farmacia',
  tema text not null,
  requisito text not null,
  norma_ref text not null,                          -- document_key en digemid_normas
  articulo text,                                    -- solo si se verifico en el texto
  pagina_norma integer not null,
  cita text not null,                               -- literal, verificada en la pagina
  estado text not null default 'borrador' check (estado in ('borrador', 'validado', 'descartado')),
  validado_por text,
  validado_en timestamptz,
  creado_en timestamptz not null default now()
);

create index if not exists digemid_poes_requisitos_estado_idx
  on digemid_poes_requisitos (tipo_establecimiento, estado);

alter table digemid_poes_requisitos enable row level security;

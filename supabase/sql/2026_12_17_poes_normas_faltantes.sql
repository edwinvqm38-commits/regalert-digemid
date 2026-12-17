-- Cola de normas que los POES citan y que NO estan en digemid_normas.
-- La llena el analisis de POES (scripts/poes_analizar_pendientes.py) y la lista
-- el comando /normasfaltantes del bot (solo administradores). RLS sin politicas:
-- solo la service role (bot y workflows) accede, igual que digemid_poes.
create table if not exists digemid_normas_faltantes (
  etiqueta text primary key,                       -- "LEY 26842", "DS 19-2001"
  tipo text not null,
  numero integer not null,
  anio integer,
  veces_citada integer not null default 1,
  poes_ids uuid[] not null default '{}',
  estado text not null default 'pendiente'
    check (estado in ('pendiente', 'cargada', 'descartada')),
  document_key text,                               -- clave en digemid_normas cuando ya se cargo
  primera_vez timestamptz not null default now(),
  ultima_vez timestamptz not null default now()
);

create index if not exists digemid_normas_faltantes_estado_idx
  on digemid_normas_faltantes (estado, veces_citada desc);

alter table digemid_normas_faltantes enable row level security;

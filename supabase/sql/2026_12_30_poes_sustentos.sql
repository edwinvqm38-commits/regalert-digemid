-- Archivos con que una persona sustenta que levanto una observacion de su POES.
-- `observacion` es la posicion en reporte_ia.hallazgos, igual que en avance.web.
create table if not exists digemid_poes_sustentos (
  id uuid primary key,
  poes_id uuid not null references digemid_poes (id) on delete cascade,
  chat_id text not null,
  observacion integer not null check (observacion >= 0),
  nombre text not null,
  ruta text not null unique,
  bytes integer not null check (bytes > 0),
  creado_en timestamptz not null default now()
);
create index if not exists idx_poes_sustentos_poes on digemid_poes_sustentos (poes_id);
create index if not exists idx_poes_sustentos_chat on digemid_poes_sustentos (chat_id);

-- RLS sin politicas: solo service role.
alter table digemid_poes_sustentos enable row level security;
revoke all on digemid_poes_sustentos from anon, authenticated;

-- Bucket privado y separado de los manuales. Limite por archivo: 10 MB.
insert into storage.buckets (id, name, public, file_size_limit, allowed_mime_types)
values ('poes-sustentos', 'poes-sustentos', false, 10485760, array['application/pdf', 'image/jpeg'])
on conflict (id) do nothing;

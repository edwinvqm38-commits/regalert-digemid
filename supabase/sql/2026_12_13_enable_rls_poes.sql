-- Los POES de usuarios (texto completo de sus manuales y reportes) no deben
-- ser legibles con la anon key publica. Con RLS habilitado y SIN politicas,
-- anon/authenticated no ven nada; el service role (bot y scripts) sigue
-- saltandose RLS, asi que no cambia ningun flujo existente.
alter table if exists digemid_poes enable row level security;
alter table if exists digemid_poes_pendientes enable row level security;

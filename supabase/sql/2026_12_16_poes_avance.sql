-- Avance del checklist de levantamiento de observaciones que el usuario reporta
-- desde el bot (/poesavance): {"lev":["A-01"],"conf":["A-02"],"na":["E-01"]}.
-- Columnas nullable y aditivas: no afectan filas ni flujos existentes.
alter table if exists digemid_poes add column if not exists avance jsonb;
alter table if exists digemid_poes add column if not exists avance_en timestamptz;

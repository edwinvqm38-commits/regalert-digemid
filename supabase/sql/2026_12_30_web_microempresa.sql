-- Si el establecimiento está calificado como microempresa. null: la persona no lo sabe.
alter table digemid_web_perfil add column if not exists microempresa boolean;

-- Идентификаторы уже используются в отчётах и в документах MongoDB.
CREATE TABLE public.universities (
    id uuid PRIMARY KEY,
    name text NOT NULL,
    short_name text,
    address text,
    website text
);

CREATE TABLE public.institutes (
    id uuid PRIMARY KEY,
    university_id uuid NOT NULL REFERENCES public.universities (id),
    name text NOT NULL,
    short_name text,
    dean text,
    UNIQUE (university_id, id)
);

CREATE TABLE public.departments (
    id uuid PRIMARY KEY,
    university_id uuid NOT NULL,
    institute_id uuid NOT NULL,
    name text NOT NULL,
    short_name text,
    head text,
    FOREIGN KEY (university_id, institute_id) REFERENCES public.institutes (university_id, id)
);
CREATE INDEX departments_university_institute_idx ON public.departments (university_id, institute_id, id);

-- В событии удаления института или кафедры нужен UUID вуза, а не только PK строки.
ALTER TABLE public.universities REPLICA IDENTITY FULL;
ALTER TABLE public.institutes REPLICA IDENTITY FULL;
ALTER TABLE public.departments REPLICA IDENTITY FULL;

-- Кафедру можно перенести между институтами одного вуза. Смена вуза потребовала бы обновить два документа.
CREATE FUNCTION public.lab5_keep_org_id() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Нельзя менять UUID записи или её вуза' USING ERRCODE = 'check_violation';
END;
$$;

CREATE TRIGGER universities_keep_id
BEFORE UPDATE ON public.universities FOR EACH ROW
WHEN (OLD.id IS DISTINCT FROM NEW.id)
EXECUTE FUNCTION public.lab5_keep_org_id();

CREATE TRIGGER institutes_keep_owner
BEFORE UPDATE ON public.institutes FOR EACH ROW
WHEN (OLD.id IS DISTINCT FROM NEW.id OR OLD.university_id IS DISTINCT FROM NEW.university_id)
EXECUTE FUNCTION public.lab5_keep_org_id();

CREATE TRIGGER departments_keep_owner
BEFORE UPDATE ON public.departments FOR EACH ROW
WHEN (OLD.id IS DISTINCT FROM NEW.id OR OLD.university_id IS DISTINCT FROM NEW.university_id)
EXECUTE FUNCTION public.lab5_keep_org_id();

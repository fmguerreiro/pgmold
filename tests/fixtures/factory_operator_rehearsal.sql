CREATE FUNCTION public.factory_rehearsal_eq(a integer, b integer) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT AS $$ SELECT a = b $$;

CREATE OPERATOR public.#=# (
    FUNCTION = public.factory_rehearsal_eq,
    LEFTARG = integer,
    RIGHTARG = integer,
    COMMUTATOR = OPERATOR("public".#=#)
);

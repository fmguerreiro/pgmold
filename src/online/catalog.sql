-- Hash object identity, not statistics or file locations changed by writes or VACUUM.
WITH namespaces AS (
    SELECT oid, nspname, nspowner, nspacl FROM pg_namespace
    WHERE nspname IN ($1, '_pgmold') OR nspname = ANY($2::text[])
), relations AS (
    SELECT c.oid, c.relname, c.relnamespace, c.relkind, c.relowner, c.relacl,
           c.reloptions, c.reltablespace, c.relrowsecurity, c.relforcerowsecurity, c.relreplident
    FROM pg_class c JOIN namespaces n ON n.oid=c.relnamespace
    WHERE n.nspname<>$1 OR c.oid=$4::bigint::oid OR
      (c.relkind='i' AND c.relname IS DISTINCT FROM $3::name AND EXISTS (
        SELECT FROM pg_index i WHERE i.indrelid=$4::bigint::oid AND i.indexrelid=c.oid
      ))
), objects AS (
    SELECT n::text AS item FROM namespaces n
    UNION ALL SELECT r::text FROM relations r
    UNION ALL SELECT ROW(a.attrelid,a.attnum,a.attname,a.atttypid,a.atttypmod,a.attnotnull,
                         a.attidentity,a.attgenerated,a.attcollation,a.attacl)::text
        FROM pg_attribute a WHERE a.attrelid = ANY(ARRAY(SELECT oid FROM relations))
          AND a.attnum>0 AND NOT a.attisdropped
    UNION ALL SELECT d::text FROM pg_attrdef d WHERE d.adrelid = ANY(ARRAY(SELECT oid FROM relations))
    UNION ALL SELECT i::text FROM pg_index i WHERE i.indexrelid = ANY(ARRAY(SELECT oid FROM relations))
    UNION ALL SELECT c::text FROM pg_constraint c WHERE c.conrelid IN (SELECT oid FROM relations)
        OR c.confrelid IN (SELECT oid FROM relations)
    UNION ALL SELECT t::text FROM pg_trigger t WHERE t.tgrelid = ANY(ARRAY(SELECT oid FROM relations))
    UNION ALL SELECT p::text FROM pg_policy p WHERE p.polrelid = ANY(ARRAY(SELECT oid FROM relations))
    UNION ALL SELECT w::text FROM pg_rewrite w WHERE w.ev_class = ANY(ARRAY(SELECT oid FROM relations))
    UNION ALL SELECT w::text FROM pg_rewrite w JOIN pg_depend d
      ON d.classid='pg_rewrite'::regclass AND d.objid=w.oid
      WHERE d.refclassid='pg_class'::regclass AND d.refobjid=$4::bigint::oid
    UNION ALL SELECT f::text FROM pg_proc f JOIN pg_namespace n ON n.oid=f.pronamespace
      WHERE n.nspname='_pgmold' OR n.nspname=ANY($2::text[]) OR
        (n.nspname NOT IN ('pg_catalog','information_schema') AND f.prokind IN ('f','p')
          AND (EXISTS (SELECT FROM relations r WHERE r.oid=$4::bigint::oid AND strpos(lower(f.prosrc),lower(r.relname))>0)
            OR EXISTS (SELECT FROM unnest($5::text[]) col WHERE strpos(lower(f.prosrc),lower(col))>0)))
    UNION ALL SELECT d::text FROM pg_description d WHERE d.objoid = ANY(ARRAY(SELECT oid FROM relations))
      AND d.classoid='pg_class'::regclass
)
SELECT encode(sha256(convert_to(string_agg(item, E'\n' ORDER BY item COLLATE "C"), 'UTF8')), 'hex')
FROM objects

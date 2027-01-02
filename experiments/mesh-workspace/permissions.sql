-- PostgreSQL implementation. Every probe appears exactly once, including denials.
WITH matched AS (
  SELECT q.*, s.team FROM probes q
  JOIN spaces s ON (q.t,q.w)=(s.t,s.w) AND s.live=1
  JOIN projects p ON (q.t,q.w,q.p)=(p.t,p.w,p.p) AND p.live=1
  WHERE NOT EXISTS (SELECT FROM roots r WHERE r.t=q.t AND r.p=q.p AND r.w<>q.w)
), direct AS (
  SELECT m.name, true AS binding FROM matched m JOIN owners o
    ON (o.t,o.w,o.u)=(m.t,m.w,m.u)
  UNION ALL
  SELECT m.name, g.permission='write' FROM matched m JOIN members g
    ON (g.t,g.w,g.u)=(m.t,m.w,m.u) AND g.active=1 AND g.derived=0
  WHERE g.permission IN ('read','write') AND (
    (g.kind='space' AND g.resource=m.w) OR (g.kind='project' AND g.resource=m.p)
    OR (g.kind='root' AND g.resource IN (SELECT r FROM roots WHERE t=m.t AND p=m.p)))
), rights AS (
  SELECT name, bool_or(binding) AS binding FROM direct GROUP BY name
), invited AS (
  SELECT m.name FROM matched m JOIN tickets v
    ON (m.t,m.k,m.p,m.u)=(v.t,v.k,v.p,v.u)
  WHERE v.live=1 AND v.expires>100 AND v.chats=1 AND v.selected IN (0,m.task)
)
SELECT json_build_array(q.name,coalesce(d.binding,false),
  CASE
    WHEN c.task IS NULL THEN 'none'
    WHEN q.k=0 AND d.name IS NULL THEN 'none'
    WHEN q.k<>0 AND v.name IS NULL THEN 'none'
    WHEN q.u IN (c.creator,c.origin) THEN 'author'
    WHEN c.audience='organization' OR (m.team=0 AND v.name IS NOT NULL) THEN 'viewer'
    ELSE 'none'
  END)
FROM probes q LEFT JOIN matched m USING(name)
LEFT JOIN rights d USING(name) LEFT JOIN invited v USING(name)
LEFT JOIN chats c ON (m.t,m.w,m.p,m.task)=(c.t,c.w,c.p,c.task)
ORDER BY q.name;

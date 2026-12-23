-- What `check-families` prints from the `families` view: each overrun question, then one line of totals.
SELECT 'overrun ' || label || ': ' || question || ': ' || experiments || ' experiments over a family of ' || family
FROM families
WHERE overrun
ORDER BY label, question;
SELECT 'Questions within their family: ' || count(*) FILTER (WHERE standing = 'declared' AND NOT overrun)
    || '; over it: ' || count(*) FILTER (WHERE overrun)
    || '; experiments unfamilied: ' || coalesce(sum(experiments) FILTER (WHERE standing = 'undeclared'), 0)
    || '; predating the family: ' || coalesce(sum(experiments) FILTER (WHERE standing = 'predated'), 0)
FROM families;

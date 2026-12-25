-- What `check-families` prints from the `families` view: each overrun question, then one line of totals.
SELECT 'overrun ' || label || ': ' || question || ': ' || trials || ' trials of ' || experiments
    || ' experiments over a family of ' || family
FROM families
WHERE overrun
ORDER BY label, question;
SELECT 'Questions within their family: ' || count(*) FILTER (WHERE standing = 'declared' AND NOT overrun)
    || '; over it: ' || count(*) FILTER (WHERE overrun)
    || '; experiments unfamilied: ' || coalesce(sum(experiments) FILTER (WHERE standing = 'undeclared'), 0)
    || ' (' || coalesce(sum(trials) FILTER (WHERE standing = 'undeclared'), 0) || ' trials)'
    || '; predating the family: ' || coalesce(sum(experiments) FILTER (WHERE standing = 'predated'), 0)
    || ' (' || coalesce(sum(trials) FILTER (WHERE standing = 'predated'), 0) || ' trials)'
FROM families;

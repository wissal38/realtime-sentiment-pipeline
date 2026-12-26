USE sentiment;

-- Analyse 1 : répartition des sentiments
SELECT label, COUNT(*) AS nb FROM tweets_clean GROUP BY label;

-- Analyse 2 : 10 utilisateurs les plus actifs
SELECT username, COUNT(*) AS nb
FROM tweets_clean GROUP BY username ORDER BY nb DESC LIMIT 10;

-- Analyse 3 : longueur moyenne d'un tweet (en mots) par sentiment
SELECT label, ROUND(AVG(size(split(tweet_text, ' '))), 2) AS mots_moyens
FROM tweets_clean GROUP BY label;

-- Analyse 4 : 15 mots les plus fréquents des tweets positifs
SELECT mot, COUNT(*) AS nb
FROM tweets_clean LATERAL VIEW explode(split(tweet_text, ' ')) t AS mot
WHERE label = 1 AND length(mot) > 2
GROUP BY mot ORDER BY nb DESC LIMIT 15;
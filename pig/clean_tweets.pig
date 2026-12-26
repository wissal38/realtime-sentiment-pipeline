-- 1. Bibliothèque qui sait lire un CSV avec des virgules DANS les champs entre guillemets
REGISTER /pig/pig-0.17.0/lib/piggybank.jar;
DEFINE CSVExcelStorage org.apache.pig.piggybank.storage.CSVExcelStorage();

-- 2. Paramètres (on change l'entrée selon qu'on teste ou qu'on traite tout)
%default INPUT  '/data/raw/training.1600000.processed.noemoticon.csv';
%default OUTPUT '/data/clean';

-- 3. Chargement : le fichier n'a pas d'en-tête, on donne le schéma
raw = LOAD '$INPUT' USING CSVExcelStorage(',', 'NO_MULTILINE') AS (
        target:int, id:chararray, date:chararray,
        flag:chararray, user:chararray, text:chararray);

-- 4. Label binaire : 4 -> 1 (positif), 0 -> 0 (négatif). On ignore la colonne flag.
labeled = FOREACH raw GENERATE
        (target == 4 ? 1 : 0) AS label, id, date, user, text;

-- 5. Minuscules
s1 = FOREACH labeled GENERATE label, id, date, user, LOWER(text) AS text;

-- 6. Suppression des URL
s2 = FOREACH s1 GENERATE label, id, date, user,
        REPLACE(text, 'https?://\\S+|www\\.\\S+', '') AS text;

-- 7. Suppression des mentions (@utilisateur)
s3 = FOREACH s2 GENERATE label, id, date, user,
        REPLACE(text, '@\\w+', '') AS text;

-- 8. Entités HTML (&amp; &quot; &lt; ...) -> espace
s4 = FOREACH s3 GENERATE label, id, date, user,
        REPLACE(text, '&\\w+;', ' ') AS text;

-- 9. Ponctuation et caractères spéciaux : on garde lettres, chiffres, espaces
s5 = FOREACH s4 GENERATE label, id, date, user,
        REPLACE(text, '[^a-z0-9\\s]', '') AS text;

-- 10. Espaces multiples -> un seul, puis suppression des espaces aux extrémités
s6 = FOREACH s5 GENERATE label, id, date, user,
        TRIM(REPLACE(text, '\\s+', ' ')) AS text;

-- 11. On retire les tweets devenus vides (ex : un tweet qui n'était qu'une URL)
clean = FILTER s6 BY text IS NOT NULL AND SIZE(text) > 0;

-- 12. Sauvegarde, séparée par des tabulations (pas de risque de conflit avec le texte)
STORE clean INTO '$OUTPUT' USING PigStorage('\t');
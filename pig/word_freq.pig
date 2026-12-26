%default INPUT  '/data/clean';
%default OUTPUT '/data/word_freq';

-- 1. Chargement des tweets nettoyés (séparés par des tabulations)
clean = LOAD '$INPUT' USING PigStorage('\t') AS (
        label:int, id:chararray, date:chararray, user:chararray, text:chararray);

-- 2. Une ligne par mot
words = FOREACH clean GENERATE label, FLATTEN(TOKENIZE(text)) AS word;

-- 3. On retire les mots de 2 lettres ou moins
long_words = FILTER words BY SIZE(word) > 2;

-- 4. On retire les mots vides fréquents (MATCHES = correspondance exacte avec l'une des options)
useful = FILTER long_words BY NOT (word MATCHES 'the|and|for|you|that|this|with|have|are|but|not|was|just|its|your|they|what|all|get|out|can|will|from|about|had|has|got|one|been|were|too');

-- 5. Comptage par (sentiment, mot)
grouped = GROUP useful BY (label, word);
freq    = FOREACH grouped GENERATE group.label AS label, group.word AS word,
                                    COUNT(useful) AS n;

-- 6. Top 50 des mots positifs et négatifs
pos = FILTER freq BY label == 1;
neg = FILTER freq BY label == 0;
pos_sorted = ORDER pos BY n DESC;
neg_sorted = ORDER neg BY n DESC;
pos_top = LIMIT pos_sorted 50;
neg_top = LIMIT neg_sorted 50;

-- 7. Sauvegarde dans HDFS
STORE pos_top INTO '$OUTPUT/pos' USING PigStorage('\t');
STORE neg_top INTO '$OUTPUT/neg' USING PigStorage('\t');
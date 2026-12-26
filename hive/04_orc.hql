USE sentiment;

DROP TABLE IF EXISTS tweets_orc;
CREATE TABLE tweets_orc STORED AS ORC AS SELECT * FROM tweets_clean;

SELECT label, COUNT(*) FROM tweets_clean GROUP BY label;
SELECT label, COUNT(*) FROM tweets_orc GROUP BY label;
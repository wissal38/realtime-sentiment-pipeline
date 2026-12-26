CREATE DATABASE IF NOT EXISTS sentiment;
USE sentiment;

DROP TABLE IF EXISTS tweets_clean;
CREATE EXTERNAL TABLE tweets_clean (
  label INT,
  tweet_id STRING,
  tweet_date STRING,
  username STRING,
  tweet_text STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/data/clean';

SELECT COUNT(*) AS nb_tweets FROM tweets_clean;
SELECT * FROM tweets_clean LIMIT 3;
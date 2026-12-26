USE sentiment;

SELECT from_unixtime(unix_timestamp(tweet_date,'EEE MMM dd HH:mm:ss zzz yyyy'), 'yyyy-MM-dd') AS jour,
       label, COUNT(*) AS nb
FROM tweets_clean
GROUP BY from_unixtime(unix_timestamp(tweet_date,'EEE MMM dd HH:mm:ss zzz yyyy'), 'yyyy-MM-dd'), label
ORDER BY jour, label;

SELECT
    ROUND(
        COUNT(DISTINCT CASE WHEN t2.player_id IS NOT NULL THEN t1.player_id END) 
        / COUNT(DISTINCT t1.player_id), 2
    ) AS fraction
FROM
    (
        SELECT player_id, MIN(event_date) AS first_login
        FROM activity
        GROUP BY player_id
    ) t1
LEFT JOIN activity t2
    ON t1.player_id = t2.player_id
    AND t2.event_date = DATE_ADD(t1.first_login, INTERVAL 1 DAY);

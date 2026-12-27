-- Partitions of each topic held by each object that contains it.
select l.topic_name, min(n), percentile_disc(0.5) within group (order by n) as p50, max(n), count(*) as objects
from (select file_id, topic_id, count(distinct partition) n from batches group by 1, 2) x
join logs l on l.topic_id = x.topic_id and l.partition = 0
group by 1 order by 1;

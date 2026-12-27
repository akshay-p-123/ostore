-- One row per stored object: which topics its remaining batches belong to.
select f.object_key, f.state, f.reason, f.size,
       coalesce(string_agg(distinct l.topic_name, '+' order by l.topic_name), '') as topics,
       count(b.batch_id) as batches, f.marked_for_deletion_at
from files f
left join batches b on b.file_id = f.file_id
left join logs l on l.topic_id = b.topic_id and l.partition = b.partition
group by f.file_id
order by f.committed_at;

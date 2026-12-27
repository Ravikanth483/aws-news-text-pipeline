-- Semantic nearest-neighbour search over the embeddings, in plain SQL.
--
-- The embeddings are L2-normalized, so cosine similarity reduces to a dot
-- product. Athena has no vector type, so the dot product is expressed as
-- zip_with (element-wise multiply) followed by reduce (sum).
--
-- This is a sanity check, not a serving path. Scanning every vector per query
-- is fine for 45k documents and hopeless at scale - production would use
-- OpenSearch k-NN, pgvector, or a dedicated vector store.

WITH target AS (
  SELECT embedding AS v, title AS t
  FROM embeddings
  WHERE year = '2019' AND publication = 'Reuters'
  LIMIT 1
)
SELECT
  e.publication,
  e.title,
  ROUND(
    reduce(
      zip_with(e.embedding, (SELECT v FROM target), (a, b) -> a * b),
      0.0,
      (s, x) -> s + x,
      s -> s
    ), 4
  ) AS cosine_sim
FROM embeddings e
WHERE e.year = '2019'
ORDER BY cosine_sim DESC
LIMIT 5;

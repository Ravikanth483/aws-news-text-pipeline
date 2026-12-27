-- Validation queries used to verify each zone of the lake.

-- 1. Row count in the raw zone. Full scan: ~153 MB.
SELECT COUNT(*) AS total FROM raw;

-- 2. Same question, one partition. Partition pruning: ~39 MB.
SELECT publication, COUNT(*) AS n
FROM raw
WHERE year = '2019'
GROUP BY publication
ORDER BY n DESC;

-- 3. Processed zone, selected columns only.
-- Partitioning plus columnar storage: under 1 MB.
SELECT publication, COUNT(*) AS n, AVG(token_count) AS avg_tokens
FROM processed
WHERE year = '2019'
GROUP BY publication
ORDER BY n DESC;

-- 4. Confirm every embedding has the expected dimensionality.
SELECT publication, COUNT(*) AS docs, cardinality(embedding) AS dims
FROM embeddings
WHERE year = '2019'
GROUP BY publication, cardinality(embedding)
ORDER BY docs DESC;

-- 5. Article length distribution by publication - editorial signal that
-- falls out of the pipeline for free.
SELECT publication,
       COUNT(*) AS articles,
       ROUND(AVG(token_count)) AS avg_tokens,
       MIN(token_count) AS min_tokens,
       MAX(token_count) AS max_tokens
FROM processed
GROUP BY publication
ORDER BY articles DESC
LIMIT 20;

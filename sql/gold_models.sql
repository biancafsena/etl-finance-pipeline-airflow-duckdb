-- gold_models.sql
SELECT product,
       COUNT(*) AS n_ops,
       SUM(amount) AS vol_total,
       SUM(CASE WHEN status='chargeback' THEN 1 ELSE 0 END) AS chargebacks
FROM fact_transactions
WHERE amount >= 10
GROUP BY 1
ORDER BY 3 DESC;

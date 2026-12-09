SELECT COUNT(*), SUM(l_extendedprice) FROM lineitem;

SELECT o.o_custkey, COUNT(*), SUM(l.l_extendedprice)
FROM orders o JOIN lineitem l ON o.o_orderkey = l.l_orderkey
GROUP BY o.o_custkey ORDER BY 3 DESC LIMIT 10;

SELECT l.l_orderkey, COUNT(*), SUM(l.l_extendedprice)
FROM lineitem l GROUP BY l.l_orderkey ORDER BY 2 DESC LIMIT 10;

SELECT COUNT(*), SUM(l.l_extendedprice)
FROM orders o JOIN lineitem l ON o.o_orderkey = l.l_orderkey
WHERE o.o_orderdate >= '2024-06-01';

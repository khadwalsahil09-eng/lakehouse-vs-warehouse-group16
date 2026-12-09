DROP TABLE IF EXISTS lineitem;
DROP TABLE IF EXISTS orders;
CREATE TABLE orders (
  o_orderkey   INT PRIMARY KEY,
  o_custkey    INT NOT NULL,
  o_totalprice NUMERIC(10,2) NOT NULL,
  o_orderdate  DATE NOT NULL
);
CREATE TABLE lineitem (
  l_orderkey      INT NOT NULL REFERENCES orders(o_orderkey),
  l_linenumber    INT NOT NULL,
  l_quantity      INT NOT NULL,
  l_extendedprice NUMERIC(10,2) NOT NULL,
  PRIMARY KEY (l_orderkey, l_linenumber)
);
CREATE INDEX idx_lineitem_orderkey ON lineitem(l_orderkey);
CREATE INDEX idx_orders_orderdate ON orders(o_orderdate);

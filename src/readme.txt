-- Kiểm tra topic kafka
docker exec -it demo-kafka-1 kafka-topics --list --bootstrap-server localhost:9092

-- Kiểm tra trạng thái connect
curl http://localhost:8083/connectors | jq

-- Start lại OLTP trong docker, sau đó truy cập vào:
docker exec -it demo-postgres_oltp-1 psql -U debezium -d shop    
select * from customers;
-- lúc này chưa có các table, vào file init_oltp.sql để chạy lại các table + data:



-- Connect debezium -> OLTP
curl -X POST -H "Content-Type: application/json" \
    --data @connectors/debezium-oltp-postgres.json \
    http://localhost:8083/connectors


-- Xem lại các topic đã có chưa
docker exec -it demo-kafka-1 kafka-topics --list --bootstrap-server localhost:9092


-- Chạy spark -> nhận dữ liệu từ kafka topic
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0 streaming_etl.py

-- Truy cập OLTP    

-- Truy cập DWH 
docker exec -it demo-postgres_dwh-1 psql -U dwh -d dwhdb


INSERT INTO dim_date (dt, year, month, day) VALUES
('2025-12-01', 2025, 12, 1),
('2025-12-02', 2025, 12, 2),
('2025-12-03', 2025, 12, 3);


INSERT INTO fact_sales (order_id, customer_sk, product_sk, quantity, price, total_amount, order_ts)
VALUES
-- Order 1: Alice
(1, 1, 1, 1, 120.0, 120.0, '2025-12-01 10:00:00'),
(1, 1, 2, 1, 250.0, 250.0, '2025-12-01 10:00:00'),

-- Order 2: Bob
(2, 2, 2, 2, 250.5, 501.0, '2025-12-02 11:00:00'),
(2, 2, 3, 1, 500.0, 500.0, '2025-12-02 11:00:00'),

-- Order 3: Charlie
(3, 3, 3, 1, 500.0, 500.0, '2025-12-02 15:00:00'),

-- Order 4: David
(4, 4, 4, 2, 300.0, 600.0, '2025-12-03 09:30:00'),
(4, 4, 5, 2, 350.0, 700.0, '2025-12-03 09:30:00'),

-- Order 5: Eve
(5, 5, 4, 1, 300.0, 300.0, '2025-12-03 14:20:00');




nguyencaoky@Nguyens-MacBook-Air spark-app % docker exec -it demo-postgres_dwh-1 psql -U dwh -d dwhdb -c "\COPY (SELECT * FROM dim_product) TO '/tmp/dim_product.csv' CSV HEADER;"

COPY 3
nguyencaoky@Nguyens-MacBook-Air spark-app % docker cp demo-postgres_dwh-1:/tmp/dim_product.csv /Users/nguyencaoky/Desktop/dim_product.csv

Successfully copied 2.05kB to /Users/nguyencaoky/Desktop/dim_product.csv
nguyencaoky@Nguyens-MacBook-Air spark-app % docker exec -it demo-postgres_dwh-1 psql -U dwh -d dwhdb -c "\COPY (SELECT * FROM dim_date) TO '/tmp/dim_date.csv' CSV HEADER;"

COPY 3
nguyencaoky@Nguyens-MacBook-Air spark-app % docker cp demo-postgres_dwh-1:/tmp/dim_date.csv /Users/nguyencaoky/Desktop/dim_date.csv

Successfully copied 2.05kB to /Users/nguyencaoky/Desktop/dim_date.csv
nguyencaoky@Nguyens-MacBook-Air spark-app % docker exec -it demo-postgres_dwh-1 psql -U dwh -d dwhdb -c "\COPY (SELECT * FROM fact_sales) TO '/tmp/fact_sales.csv' CSV HEADER;" 

COPY 8
nguyencaoky@Nguyens-MacBook-Air spark-app % docker cp demo-postgres_dwh-1:/tmp/fact_sales.csv /Users/nguyencaoky/Desktop/fact_sales.csv

Successfully copied 2.56kB to /Users/nguyencaoky/Desktop/fact_sales.csv
nguyencaoky@Nguyens-MacBook-Air spark-app % docker exec -it demo-postgres_dwh-1 psql -U dwh -d dwhdb -c "\COPY (SELECT * FROM fact_orders_raw) TO '/tmp/fact_orders_raw.csv' CSV HEADER;"

COPY 0
nguyencaoky@Nguyens-MacBook-Air spark-app % docker cp demo-postgres_dwh-1:/tmp/fact_orders_raw.csv /Users/nguyencaoky/Desktop/fact_orders_raw.csv

Successfully copied 2.05kB to /Users/nguyencaoky/Desktop/fact_orders_raw.csv





-- Truy cập kafka để kiểm tra message
docker exec -it demo-kafka-1 bash

/usr/bin/kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic shop_postgres.public.customers \
  --from-beginning \
  --max-messages 10


  /usr/bin/kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic shop_postgres.public.products \
  --from-beginning \
  --max-messages 10








-- Đọc file parquet
spark-submit read_parquet.py


-- App post data -> OLTP
curl -X POST -H "Content-Type: application/json" -d '{
  "customer_id":1,
  "items":[{"product_id":1,"quantity":17},{"product_id":2,"quantity":17}]
}' http://localhost:5000/create_order


curl -X POST http://localhost:5001/create_customer \
  -H "Content-Type: application/json" \
  -d '{"email":"dinhkhanh@example.com","name":"Khanh AAA"}'


pip install psycopg2-binary


rm -rf checkpoint/*   


curl -X DELETE http://localhost:8083/connectors/shop-postgres-connector


---


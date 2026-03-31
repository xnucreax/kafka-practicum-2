// Создать с партициями
kafka-topics.sh --create --topic my-topic --partitions 5 --replication-factor 2 --bootstrap-server localhost:9092
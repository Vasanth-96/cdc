#!/bin/bash
set -e

echo "⏳ Waiting for MongoDB startup..."
sleep 8

echo "⚡ Initiating SOURCE replica set..."
docker exec mongo-source mongosh --quiet --eval "rs.initiate({_id:'rs0',members:[{_id:0,host:'mongo-source:27017'}]})" || true

echo "⏳ Waiting for PRIMARY election..."
sleep 5

echo "⚡ Insert sample data in SOURCE..."
docker exec mongo-source mongosh testdb --eval "
db.customers.insertMany([{name:'A'},{name:'B'}]);
db.users.insertMany([{user:'U1'},{user:'U2'}]);
db.tenants.insertMany([{tenant:'T1'},{tenant:'T2'}]);
"

echo "⏳ Waiting for Kafka Connect REST..."
until curl -s http://localhost:8083/ > /dev/null ; do sleep 2 ; done

echo "⚡ Creating Mongo SOURCE connector..."
curl -s -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "mongo-source",
    "config": {
      "connector.class": "com.mongodb.kafka.connect.MongoSourceConnector",
      "connection.uri": "mongodb://mongo-source:27017/?replicaSet=rs0",
      "database": "testdb",
      "collection": "customers",
      "topic.prefix": "dbz",
      "publish.full.document": "true",
      "output.format.value": "json",
      "poll.await.time.ms": "1500",
      "tasks.max": "1"
    }
  }'

echo "⚡ Creating Mongo SINK connector..."
curl -s -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "mongo-sink",
    "config": {
      "connector.class": "com.mongodb.kafka.connect.MongoSinkConnector",
      "tasks.max": "1",
      "topics": "dbz.testdb.customers",
      "connection.uri": "mongodb://mongo-target:27017",
      "database": "testdb",
      "collection": "customers",
      "document.id.strategy": "com.mongodb.kafka.connect.sink.processor.id.strategy.ProvidedInValueStrategy"
    }
  }'

echo "🎉 CDC pipeline ready!"

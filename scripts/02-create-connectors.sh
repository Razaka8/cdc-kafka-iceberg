#!/bin/bash

echo "Ajout du connector source postgres"

curl -X POST -H "Content-Type: application/json" http://localhost:8083/connectors -d  @connectors\source\source-postgres-ecommerce.json

sleep 5

echo "Ajout du connector sink Iceberg"

curl -X POST -H "Content-Type: application/json" http://localhost:8083/connectors -d  @connectors\sink\sink-ecommerce-iceberg.json

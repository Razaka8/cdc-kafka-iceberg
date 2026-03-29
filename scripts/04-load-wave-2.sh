#!/bin/bash

docker container cp ./sql/sample-data/wave-2-updates.sql psql-src:/home


docker exec psql-src psql -U user1 -d mydb_1 -f /home/wave-2-updates.sql

echo "Insertion des données wave-2 réussi!!"
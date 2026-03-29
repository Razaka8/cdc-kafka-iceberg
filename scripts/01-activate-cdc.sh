#!/bin/bash

# Activation du cdc
echo "seting wal level to logical..."
docker exec psql-src psql -U user1 -d mydb_1 -c "alter system set wal_level=logical"

sleep 3

# reboot container
echo " Reboot container..."
docker container restart psql-src 

sleep 3

# Verification
echo "Verification:"
docker exec psql-src psql -U user1 -d mydb_1 -c "select name, setting from pg_settings where name='wal_level'"
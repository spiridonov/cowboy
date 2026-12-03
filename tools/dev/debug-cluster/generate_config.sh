#!/usr/bin/env bash

set -e

go tool github.com/evrblk/monstera/cmd/monstera config init \
  --node-id=node-1 --node-address=localhost:8001 --node-zone=zone-a \
  --node-id=node-2 --node-address=localhost:8002 --node-zone=zone-b \
  --node-id=node-3 --node-address=localhost:8003 --node-zone=zone-c \
  --output=./cluster_config.json

go tool github.com/evrblk/monstera/cmd/monstera config add-application \
  --config=./cluster_config.json \
  --name=CowboyIdService \
  --implementation=CowboyIdService \
  --shards-count=1

go tool github.com/evrblk/monstera/cmd/monstera config add-application \
  --config=./cluster_config.json \
  --name=CowboyStagingService \
  --implementation=CowboyStagingService \
  --shards-count=2

go tool github.com/evrblk/monstera/cmd/monstera config add-application \
  --config=./cluster_config.json \
  --name=CowboyIngester \
  --implementation=CowboyIngester \
  --shards-count=4

go tool github.com/evrblk/monstera/cmd/monstera config add-application \
  --config=./cluster_config.json \
  --name=CowboyIndexer \
  --implementation=CowboyIndexer \
  --shards-count=2

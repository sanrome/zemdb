#!/bin/sh
# A client that opens and never answers again.
echo '{"id":0,"answer":{"Ok":"Done"}}'
exec sleep 600

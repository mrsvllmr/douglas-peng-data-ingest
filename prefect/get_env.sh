#!/bin/bash

if [ -n "$EXECUTION_ENV" ]; then
    echo "$EXECUTION_ENV-$(date +"%y%m%d")-$(git rev-parse --short=3 HEAD)"
else
    echo "dev-$(date +"%y%m%d")-$(git rev-parse --short=3 HEAD)"
fi

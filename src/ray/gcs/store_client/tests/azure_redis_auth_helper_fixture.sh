#!/usr/bin/env sh
set -eu
test "$1" = "--credential-pipe"
printf 'v1\n4102444800\nfixture-token\n' >&3

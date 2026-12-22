#!/bin/sh
# Cargo runner: give the programs that need it CAP_NET_RAW, then run them
case "${1##*/}" in
morgul-live | deluge)
  getcap "$1" | grep -q cap_net_raw || sudo setcap cap_net_raw+ep "$1" || exit
  ;;
esac
exec "$@"


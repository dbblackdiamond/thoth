# Sourced by the Server-side scripts. As root: the system unit, /etc/thoth, /var/lib/thoth,
# /opt/thoth/bin. As another user (the dry run): the user's systemd manager, the same tree under
# $THOTH_PREFIX (default ~/thoth-session).
# shellcheck disable=SC2034  # used by the scripts that source it
if [ "$(id -u)" = 0 ]; then
  P=; SC=(systemctl); JC=(journalctl); UNIT_DIR=/etc/systemd/system
else
  P=${THOTH_PREFIX:-$HOME/thoth-session}; SC=(systemctl --user); JC=(journalctl --user)
  UNIT_DIR=$HOME/.config/systemd/user
fi
BIN_DIR=$P/opt/thoth/bin
ETC=$P/etc/thoth
VAR=$P/var/lib/thoth   # data dirs: $VAR/<name>; the configs' data_dir $VAR/data links to one
ADMIN=127.0.0.1:8081

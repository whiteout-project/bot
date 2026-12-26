#!/bin/sh

echo "[WSDB] for more information please see https://github.com/whiteout-project/bot"

cd /app

if [ -z "${DISCORD_BOT_TOKEN}" ]; then
    echo "please set DISCORD_BOT_TOKEN"
    exit 1
fi

echo "${DISCORD_BOT_TOKEN}" > bot_token.txt

if [ "${UPDATE}" = "0" ]; then
    ARGS="--no-update"
else
	ARGS="--autoupdate"
fi

if [ "${BETA}" = "1" ]; then
    ARGS="$ARGS --beta"
fi

# Switched with the button in the bot: that choice stays until BOT_VERSION is changed
if [ -f db/bot_version ]; then
    read -r CHOSEN BOT_VERSION_THEN < db/bot_version
    if [ "${BOT_VERSION_THEN}" = "${BOT_VERSION}" ]; then
        BOT_VERSION="${CHOSEN}"
    fi
fi

# 2 or 3: run that version of the bot
if [ -n "${BOT_VERSION}" ]; then
    ARGS="$ARGS --v${BOT_VERSION}"
fi

if [ "${DEBUG}" = "1" ]; then
    ARGS="$ARGS --debug"
fi

python main.py $ARGS